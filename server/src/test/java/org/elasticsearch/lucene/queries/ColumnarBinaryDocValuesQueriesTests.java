/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.queries;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.codecs.perfield.PerFieldDocValuesFormat;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarFieldType;
import org.elasticsearch.columnar.ColumnarNumericRangeQuery;
import org.elasticsearch.columnar.ColumnarStringAutomatonQuery;
import org.elasticsearch.columnar.ColumnarStringTermQuery;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.ScanBudget;
import org.elasticsearch.columnar.numeric.NumericBinaryPayload;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;

/**
 * A wildcard pattern as the columnar format answers it. Narrowing a pattern to a term, a prefix or a run of bytes is
 * only worth having while it finds exactly what running the automaton for the pattern would, so every pattern is
 * checked against what Lucene says it means, over each framing the column holds.
 */
public class ColumnarBinaryDocValuesQueriesTests extends ESTestCase {

    private static final String FIELD = "kw";
    private static final String[] TERMS = { "alpha", "alpine", "bravo", "charlie", "delta" };

    /**
     * The patterns worth telling apart: three that name a shape a column answers without an automaton, and
     * the rest, which have to be run as one.
     */
    private static final String[] PATTERNS = {
        "alpha",      // a whole value
        "al*",        // a start
        "*lph*",      // a run of bytes
        "*pha",       // an end, which is neither
        "al*a",       // bytes at both ends
        "alph?",      // a single unknown byte
        "*",          // every value
        "zzz*",       // nothing the column holds
        "" };

    private static Query wildcard(String field, String pattern, boolean singleValued) {
        return queries(singleValued).wildcard(field, pattern, false, NoopCircuitBreaker.INSTANCE);
    }

    private static ColumnarBinaryDocValuesQueries queries(boolean singleValued) {
        return singleValued ? ColumnarBinaryDocValuesQueries.SINGLE_VALUED : ColumnarBinaryDocValuesQueries.PAYLOAD;
    }

    /**
     * A pattern that names one of the shapes a column answers directly is built as that query, so the column
     * bisects or searches for bytes rather than running an automaton over every distinct value.
     */
    public void testWildcardNarrowsToTheCheapestQuery() {
        final boolean singleValued = randomBoolean();
        assertEquals(
            ColumnarStringTermQuery.term(FIELD, new BytesRef("alpha"), singleValued, ScanBudget.UNLIMITED),
            wildcard(FIELD, "alpha", singleValued)
        );
        assertEquals(
            ColumnarStringTermQuery.prefix(FIELD, new BytesRef("al"), singleValued, ScanBudget.UNLIMITED),
            wildcard(FIELD, "al*", singleValued)
        );
        // Every value, which is a prefix of no bytes rather than an automaton.
        assertEquals(
            ColumnarStringTermQuery.prefix(FIELD, new BytesRef(""), singleValued, ScanBudget.UNLIMITED),
            wildcard(FIELD, "*", singleValued)
        );
        assertEquals(
            ColumnarStringTermQuery.contains(FIELD, new BytesRef("lph"), singleValued, ScanBudget.UNLIMITED),
            wildcard(FIELD, "*lph*", singleValued)
        );
    }

    /** A pattern that names none of those shapes stays an automaton. */
    public void testWildcardKeepsTheAutomatonWhereItHasTo() {
        final boolean singleValued = randomBoolean();
        // The empty pattern too: Lucene reads it as naming no value, not as naming the value of no bytes.
        for (String pattern : new String[] { "*pha", "al*a", "alph?", "**", "a*b*c", "al\\*pha", "*a?c*", "" }) {
            assertThat("pattern [" + pattern + "]", wildcard(FIELD, pattern, singleValued), instanceOf(ColumnarStringAutomatonQuery.class));
        }
        // Case folding is the automaton's business, so even a plain pattern stays one.
        assertThat(
            queries(singleValued).wildcard(FIELD, "alpha", true, NoopCircuitBreaker.INSTANCE),
            instanceOf(ColumnarStringAutomatonQuery.class)
        );
    }

    /**
     * An automaton has no equality to cache on, so the query keys on what produced it. Two queries built from the
     * same pattern have to be the same query, and two built from different patterns have to differ, or a cached
     * filter would be handed to the wrong one.
     */
    public void testCacheIdentityFollowsThePattern() {
        final boolean singleValued = randomBoolean();
        assertEquals(wildcard(FIELD, "al*a", singleValued), wildcard(FIELD, "al*a", singleValued));
        assertEquals(wildcard(FIELD, "al*a", singleValued).hashCode(), wildcard(FIELD, "al*a", singleValued).hashCode());
        assertNotEquals(wildcard(FIELD, "al*a", singleValued), wildcard(FIELD, "al*b", singleValued));
        assertNotEquals(wildcard(FIELD, "al*a", singleValued), wildcard("other", "al*a", singleValued));
    }

    /** Few distinct values, so the column carries a dictionary and a pattern is run once a term. */
    public void testLowCardinality() throws IOException {
        assertPatterns(values(between(300, 1500), d -> TERMS[d % TERMS.length]));
    }

    /** Every value distinct, so there is no dictionary and a pattern is run against the values. */
    public void testHighCardinality() throws IOException {
        assertPatterns(values(between(300, 1500), d -> "alpha-" + d));
    }

    /** Values in term order, the shape the narrowed term and prefix queries bisect rather than scan. */
    public void testSorted() throws IOException {
        final List<String> sorted = new ArrayList<>(values(between(300, 1500), d -> TERMS[d % TERMS.length]));
        sorted.sort(String::compareTo);
        assertPatterns(sorted);
    }

    /** Hot values over a long tail, so some values are named by the dictionary and the rest escape it. */
    public void testHotValuesWithTail() throws IOException {
        assertPatterns(values(between(600, 2000), d -> d % 40 == 7 ? "alpine-" + d : TERMS[d % TERMS.length]));
    }

    /** Documents without a value, which match nothing however the pattern is answered. */
    public void testSparse() throws IOException {
        assertPatterns(values(between(300, 1500), d -> d % 3 == 0 ? null : TERMS[d % TERMS.length]));
    }

    /** Values of no bytes, which a pattern accepts or does not like any other value. */
    public void testEmptyValues() throws IOException {
        assertPatterns(values(between(300, 1500), d -> d % 4 == 0 ? "" : TERMS[d % TERMS.length]));
    }

    /** A field this segment holds no value for matches nothing, whatever shape the pattern narrows to. */
    public void testFieldAbsentFromTheSegment() throws IOException {
        final boolean singleValued = randomBoolean();
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig().setCodec(columnarCodec(singleValued)))) {
                for (int d = 0; d < 200; d++) {
                    final Document doc = new Document();
                    doc.add(singleValued ? new BinaryDocValuesField("other", new BytesRef("v" + d)) : payloadField("other", "v" + d));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                for (String pattern : PATTERNS) {
                    assertEquals("pattern [" + pattern + "]", List.of(), found(searcher, wildcard(FIELD, pattern, singleValued)));
                }
            }
        }
    }

    /**
     * A scan of a column reserves what the column says it needs, not the default for a reader that
     * cannot say, and gives it back when the search is done.
     */
    public void testScanReservesTheColumnsOwnEstimateAndReleasesIt() throws IOException {
        final boolean singleValued = randomBoolean();
        try (Directory dir = newDirectory()) {
            final IndexWriterConfig config = new IndexWriterConfig().setCodec(columnarCodec(singleValued))
                .setMergePolicy(new LogDocMergePolicy());
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (String value : values(between(300, 1500), d -> "alpha-" + d)) {
                    final Document doc = new Document();
                    doc.add(singleValued ? new BinaryDocValuesField(FIELD, new BytesRef(value)) : payloadField(FIELD, value));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final BinaryDocValues column = reader.leaves().get(0).reader().getBinaryDocValues(FIELD);
                assertThat(column, instanceOf(BytesChargeable.class));
                final long expected = ((BytesChargeable) column).bytesToCharge();
                assertThat("a scan of a column has something to reserve", expected, greaterThan(0L));

                final ReservationRecorder recorder = new ReservationRecorder();
                final ContextIndexSearcher searcher = recorder.searcherOver(reader);

                searcher.count(wildcard(FIELD, "alpha-1*9", singleValued));

                assertEquals("the column's own estimate is reserved", expected, recorder.reserved.get());
                assertEquals("and released once the leaf is done", 0L, recorder.held.get());
            }
        }
    }

    /**
     * A scan of a numeric column reserves the two blocks of longs it decodes, whatever the block
     * size and whether a document holds one value or several, and gives them back when the leaf
     * is done. A field no document has reserves nothing.
     */
    public void testNumericScanReservesTheColumnsOwnEstimateAndReleasesIt() throws IOException {
        final int blockSize = 128 << between(0, 6);
        final boolean multiValued = randomBoolean();
        try (Directory dir = newDirectory()) {
            final IndexWriterConfig config = new IndexWriterConfig().setCodec(numericCodec(blockSize))
                .setMergePolicy(new LogDocMergePolicy());
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (int d = 0; d < between(300, 1500); d++) {
                    final long[] values = new long[multiValued ? between(1, 4) : 1];
                    for (int i = 0; i < values.length; i++) {
                        values[i] = between(0, 1000);
                    }
                    final Document doc = new Document();
                    doc.add(
                        new BinaryDocValuesField(
                            FIELD,
                            BytesRef.deepCopyOf(NumericBinaryPayload.encode(values, values.length, new BytesRefBuilder()))
                        )
                    );
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final BinaryDocValues column = reader.leaves().get(0).reader().getBinaryDocValues(FIELD);
                assertThat(column, instanceOf(BytesChargeable.class));
                final long expected = 2L * blockSize * Long.BYTES;
                assertEquals("the column reports two blocks of longs", expected, ((BytesChargeable) column).bytesToCharge());

                final ReservationRecorder recorder = new ReservationRecorder();
                final ContextIndexSearcher searcher = recorder.searcherOver(reader);

                searcher.count(new ColumnarNumericRangeQuery(FIELD, 100, 600, TrackingBinaryDocValues.SCAN_BUDGET));
                assertEquals("the column's own estimate is reserved", expected, recorder.reserved.get());
                assertEquals("and released once the leaf is done", 0L, recorder.held.get());

                recorder.reserved.set(0);
                searcher.count(new ColumnarNumericRangeQuery("absent", 100, 600, TrackingBinaryDocValues.SCAN_BUDGET));
                assertEquals("a field no document has reserves nothing", 0L, recorder.reserved.get());
            }
        }
    }

    public void testQueriesBuiltForTheOtherFramingAreRejectedOnAColumn() throws IOException {
        final boolean singleValued = randomBoolean();
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig().setCodec(columnarCodec(singleValued)))) {
                for (int d = 0; d < 50; d++) {
                    final String value = TERMS[d % TERMS.length];
                    final Document doc = new Document();
                    doc.add(singleValued ? new BinaryDocValuesField(FIELD, new BytesRef(value)) : payloadField(FIELD, value));
                    writer.addDocument(doc);
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                final ColumnarBinaryDocValuesQueries other = queries(singleValued == false);
                final List<Query> queries = List.of(
                    other.term(FIELD, new BytesRef("alpha")),
                    other.prefix(FIELD, "al", false),
                    other.terms(FIELD, List.of(new BytesRef("alpha"), new BytesRef("beta"))),
                    other.range(FIELD, new BytesRef("a"), new BytesRef("b"), true, true),
                    other.regexp(FIELD, "al.*", 0, 0, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, null)
                );
                for (Query query : queries) {
                    expectThrows(AssertionError.class, () -> searcher.search(query, 1));
                }
            }
        }
    }

    /** Every pattern, in both framings the column holds, against what Lucene's automaton for it finds. */
    private void assertPatterns(List<String> values) throws IOException {
        for (boolean singleValued : new boolean[] { false, true }) {
            try (Directory dir = newDirectory()) {
                final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(columnarCodec(singleValued))
                    .setMergePolicy(new LogDocMergePolicy());
                try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                    for (String value : values) {
                        final Document doc = new Document();
                        if (value != null) {
                            doc.add(singleValued ? new BinaryDocValuesField(FIELD, new BytesRef(value)) : payloadField(FIELD, value));
                        }
                        writer.addDocument(doc);
                    }
                    writer.forceMerge(1);
                }
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    final IndexSearcher searcher = new IndexSearcher(reader);
                    for (String pattern : PATTERNS) {
                        assertEquals(
                            "pattern [" + pattern + "] singleValued=" + singleValued,
                            accepted(values, pattern),
                            found(searcher, wildcard(FIELD, pattern, singleValued))
                        );
                    }
                }
            }
        }
    }

    /** The documents whose value Lucene's automaton for the pattern accepts. */
    private static List<Integer> accepted(List<String> values, String pattern) {
        final ByteRunAutomaton automaton = new ByteRunAutomaton(
            Operations.determinize(
                WildcardQuery.toAutomaton(new Term(FIELD, pattern), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT),
                Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
            )
        );
        final List<Integer> docs = new ArrayList<>();
        for (int d = 0; d < values.size(); d++) {
            final String value = values.get(d);
            if (value == null) {
                continue;
            }
            final BytesRef bytes = new BytesRef(value);
            if (automaton.run(bytes.bytes, bytes.offset, bytes.length)) {
                docs.add(d);
            }
        }
        return docs;
    }

    private static List<String> values(int count, IntFunction<String> value) {
        final List<String> values = new ArrayList<>(count);
        for (int d = 0; d < count; d++) {
            values.add(value.apply(d));
        }
        return values;
    }

    private static List<Integer> found(IndexSearcher searcher, Query query) throws IOException {
        final List<Integer> docs = new ArrayList<>();
        for (ScoreDoc hit : searcher.search(query, Integer.MAX_VALUE).scoreDocs) {
            docs.add(hit.doc);
        }
        docs.sort(Integer::compareTo);
        return docs;
    }

    private static Field payloadField(String field, String value) {
        final FieldType type = new FieldType();
        type.setDocValuesType(DocValuesType.BINARY);
        type.freeze();
        return new Field(field, BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(List.of(new BytesRef(value)))), type);
    }

    /** Every doc-values field through the columnar format, which is what makes the field a column. */
    private static Codec columnarCodec(boolean singleValued) {
        final Codec base = TestUtil.getDefaultCodec();
        final DocValuesFormat columnar = new ColumNARDocValuesFormat(
            (fieldName, type) -> NumericPipeline::defaultPipeline,
            field -> ColumnarFieldType.STRING,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            StringColumnOptionsSelector.always(StringColumnOptions.DEFAULT.withSingleValued(singleValued)),
            FormatVersion.CURRENT
        );
        return codecOver(columnar);
    }

    /**
     * Every doc-values field through the columnar format as a numeric column, in blocks of
     * {@code blockSize}.
     */
    private static Codec numericCodec(int blockSize) {
        return codecOver(
            new ColumNARDocValuesFormat((fieldName, type) -> NumericPipeline::defaultPipeline, field -> ColumnarFieldType.LONG, blockSize)
        );
    }

    private static Codec codecOver(DocValuesFormat columnar) {
        final Codec base = TestUtil.getDefaultCodec();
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

    /** A search breaker that records what the columnar scans reserve and what it still holds. */
    private static final class ReservationRecorder {
        final AtomicLong reserved = new AtomicLong();
        final AtomicLong held = new AtomicLong();
        private final CircuitBreaker breaker = new NoopCircuitBreaker("test") {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (TrackingBinaryDocValues.DECODE_BREAKER_LABEL.equals(label)) {
                    reserved.addAndGet(bytes);
                }
                held.addAndGet(bytes);
            }

            @Override
            public void addWithoutBreaking(long bytes) {
                held.addAndGet(bytes);
            }
        };

        ContextIndexSearcher searcherOver(DirectoryReader reader) throws IOException {
            final ContextIndexSearcher searcher = new ContextIndexSearcher(
                reader,
                IndexSearcher.getDefaultSimilarity(),
                IndexSearcher.getDefaultQueryCache(),
                IndexSearcher.getDefaultQueryCachingPolicy(),
                true
            );
            searcher.setCircuitBreaker(breaker);
            return searcher;
        }
    }
}
