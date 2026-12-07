/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.lucene.queries;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.index.codec.tsdb.es819.ES819TSDBDocValuesFormat;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.test.ESTestCase;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.elasticsearch.index.mapper.BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL;
import static org.elasticsearch.index.mapper.BinaryDocValuesFormat.SEPARATE_COUNT;

public class ScanningBinaryDocValuesTermQueryTests extends ESTestCase {

    public void testArrayOrderInlineNull() throws Exception {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = ArrayOrderInlineNullTestUtils.newWriter(dir)) {
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, "alpha", null, "beta"); // multi-value with an inline null slot
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, (String) null);          // all-null, immediately before a match
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, "beta");                  // single value stored raw
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName);                          // empty array
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, "gamma", "delta");        // multi-value, no beta
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    // "beta" is carried by the multi-value doc and the single-value doc; the all-null doc that immediately precedes the
                    // single-value "beta" doc must not be matched (guards advanceExact vs advance on the binary cursor).
                    assertEquals(
                        2,
                        searcher.count(new ScanningBinaryDocValuesTermQuery(fieldName, new BytesRef("beta"), ARRAY_ORDER_INLINE_NULL))
                    );
                    assertEquals(
                        1,
                        searcher.count(new ScanningBinaryDocValuesTermQuery(fieldName, new BytesRef("alpha"), ARRAY_ORDER_INLINE_NULL))
                    );
                    assertEquals(
                        0,
                        searcher.count(new ScanningBinaryDocValuesTermQuery(fieldName, new BytesRef("zeta"), ARRAY_ORDER_INLINE_NULL))
                    );
                }
            }
        }
    }

    public void testBasics() throws Exception {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            Map<String, Long> expectedCounts = new HashMap<>();
            expectedCounts.put("a", 2L);
            expectedCounts.put("b", 5L);
            expectedCounts.put("c", 1L);
            expectedCounts.put("d", 3L);
            expectedCounts.put("e", 10L);
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                for (var entry : expectedCounts.entrySet()) {
                    for (int i = 0; i < entry.getValue(); i++) {
                        Document document = new Document();

                        var field = new MultiValuedBinaryDocValuesField.SeparateCount(
                            "field",
                            MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE
                        );
                        field.add(new BytesRef(entry.getKey().getBytes(StandardCharsets.UTF_8)));
                        var countField = new NumericDocValuesField("field.counts", 1);

                        if (randomBoolean()) {
                            field.add(new BytesRef("z".getBytes(StandardCharsets.UTF_8)));
                            countField.setLongValue(field.count());
                        }
                        document.add(field);
                        document.add(countField);
                        writer.addDocument(document);
                    }
                }

                // search
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    for (var entry : expectedCounts.entrySet()) {
                        long count = searcher.count(
                            new ScanningBinaryDocValuesTermQuery(fieldName, new BytesRef(entry.getKey()), SEPARATE_COUNT)
                        );
                        assertEquals(entry.getValue().longValue(), count);
                    }
                }
            }
        }
    }

    public void testNoField() throws IOException {
        String fieldName = "field";

        // no field in index
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                writer.addDocument(new Document());
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = new ScanningBinaryDocValuesTermQuery(fieldName, new BytesRef("a"), SEPARATE_COUNT);
                    assertEquals(0, searcher.count(query));
                }
            }
        }

        // no field in segment
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                Document document = new Document();

                var field = new MultiValuedBinaryDocValuesField.SeparateCount(
                    "field",
                    MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE
                );
                field.add(new BytesRef("a".getBytes(StandardCharsets.UTF_8)));
                var countField = new NumericDocValuesField("field.counts", 1);
                document.add(field);
                document.add(countField);

                writer.addDocument(document);
                writer.commit();
                writer.addDocument(new Document());
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = new ScanningBinaryDocValuesTermQuery(fieldName, new BytesRef("a"), SEPARATE_COUNT);
                    assertEquals(1, searcher.count(query));
                }
            }
        }
    }

    /**
     * Multi-valued docs use ANY-value (OR) semantics: a doc matches if any one of its values
     * exactly equals the term.
     */
    public void testMultiValued() throws Exception {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                // doc 0: ["hello", "world"] -> "hello" equals term
                addMultiValueDoc(writer, fieldName, "hello", "world");
                // doc 1: ["foo", "bar"] -> neither equals term
                addMultiValueDoc(writer, fieldName, "foo", "bar");
                // doc 2: ["world", "hello"] -> "hello" equals term
                addMultiValueDoc(writer, fieldName, "world", "hello");
                // doc 3: single-valued "hello" -> equals term
                addSingleValueDoc(writer, fieldName, "hello");

                BytesRef term = new BytesRef("hello");
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    assertEquals(3, searcher.count(new ScanningBinaryDocValuesTermQuery(fieldName, term, SEPARATE_COUNT)));
                }
            }
        }
    }

    /**
     * With the ES819 compressed format and single-valued docs, the optimized
     * column-at-a-time iterator path is taken per leaf. Verify count matches
     * the generic slow path.
     */
    public void testSingleValued() throws Exception {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                // doc 0: "search" -> equals "search"
                addSingleValueDoc(writer, fieldName, "search");
                // doc 1: "elasticsearch" -> does not equal "search" (is a superset)
                addSingleValueDoc(writer, fieldName, "elasticsearch");
                // doc 2: "search" -> equals "search"
                addSingleValueDoc(writer, fieldName, "search");
                // doc 3: "sear" -> prefix of "search", does not equal
                addSingleValueDoc(writer, fieldName, "sear");
                // doc 4: "searcher" -> does not equal "search"
                addSingleValueDoc(writer, fieldName, "searcher");

                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    assertEquals(
                        2,
                        searcher.count(new ScanningBinaryDocValuesTermQuery(fieldName, new BytesRef("search"), SEPARATE_COUNT))
                    );
                }
            }
        }
    }

    public void testNoMatch() throws IOException {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                addSingleValueDoc(writer, fieldName, "hello");
                addSingleValueDoc(writer, fieldName, "world");

                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    assertEquals(0, searcher.count(new ScanningBinaryDocValuesTermQuery(fieldName, new BytesRef("xyz"), SEPARATE_COUNT)));
                }
            }
        }
    }

    /**
     * With single-valued docs and the ES819 format, the optimized path produces the same count as
     * a generic (non-ES819) index that uses the scanning fallback.
     */
    public void testParityBetweenOptimizedAndSlowPath() throws IOException {
        String fieldName = "field";
        BytesRef term = new BytesRef("hello");

        // slow path: plain RandomIndexWriter (no ES819 codec)
        int slowCount;
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                addSingleValueDoc(writer, fieldName, "hello");
                addSingleValueDoc(writer, fieldName, "world");
                addSingleValueDoc(writer, fieldName, "hello");
                addSingleValueDoc(writer, fieldName, "foo");

                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    slowCount = searcher.count(new ScanningBinaryDocValuesTermQuery(fieldName, term, SEPARATE_COUNT));
                }
            }
        }

        // fast path: ES819 codec, same documents
        int fastCount;
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                addSingleValueDoc(writer, fieldName, "hello");
                addSingleValueDoc(writer, fieldName, "world");
                addSingleValueDoc(writer, fieldName, "hello");
                addSingleValueDoc(writer, fieldName, "foo");

                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    fastCount = searcher.count(new ScanningBinaryDocValuesTermQuery(fieldName, term, SEPARATE_COUNT));
                }
            }
        }

        assertEquals("optimized path must produce the same count as the slow path", slowCount, fastCount);
    }

    /**
     * rewrite() returns a {@link BinaryDocValuesLengthQuery} for an empty term.
     */
    public void testRewritesEmptyTermToLengthQuery() throws IOException {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                addSingleValueDoc(writer, fieldName, "hello");

                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query rewritten = new ScanningBinaryDocValuesTermQuery(fieldName, new BytesRef(""), SEPARATE_COUNT).rewrite(searcher);
                    assertThat(rewritten, Matchers.instanceOf(BinaryDocValuesLengthQuery.class));
                }
            }
        }
    }

    /**
     * rewrite() returns {@code this} for a non-empty term regardless of the codec — the per-leaf
     * optimized-vs-scanning decision is now made inside {@code getDocIdSetIterator}.
     */
    public void testNonEmptyTermDoesNotRewrite() throws IOException {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                addSingleValueDoc(writer, fieldName, "hello");

                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    ScanningBinaryDocValuesTermQuery q = new ScanningBinaryDocValuesTermQuery(
                        fieldName,
                        new BytesRef("hello"),
                        SEPARATE_COUNT
                    );
                    assertSame("rewrite must return this for a non-empty term", q, q.rewrite(searcher));
                }
            }
        }
    }

    /**
     * ArrayOrderInlineNull-encoded multi-valued docs use the same ANY-value (OR) semantics as SeparateCount,
     * but decoded via a different code path ({@code arrayOrder=true}).
     */
    public void testMultiValuedArrayOrder() throws Exception {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                // doc 0: ["world", "hello"] (document order, not sorted) -> "hello" equals term
                addArrayOrderDoc(writer, fieldName, "world", "hello");
                // doc 1: ["foo", "bar"] -> neither equals term
                addArrayOrderDoc(writer, fieldName, "foo", "bar");
                // doc 2: single-valued "hello" -> equals term
                addArrayOrderDoc(writer, fieldName, "hello");

                BytesRef term = new BytesRef("hello");
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    assertEquals(2, searcher.count(new ScanningBinaryDocValuesTermQuery(fieldName, term, ARRAY_ORDER_INLINE_NULL)));
                }
            }
        }
    }

    /**
     * A {@code null} slot in an ArrayOrderInlineNull-encoded doc must be skipped, not matched or crash decoding.
     */
    public void testMultiValuedArrayOrderWithNullSlot() throws Exception {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                // doc 0: [null, "world", "hello"] -> "hello" equals term
                addArrayOrderDocWithNull(writer, fieldName, "world", "hello");
                // doc 1: [null, "foo", "bar"] -> neither equals term
                addArrayOrderDocWithNull(writer, fieldName, "foo", "bar");

                BytesRef term = new BytesRef("hello");
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    assertEquals(1, searcher.count(new ScanningBinaryDocValuesTermQuery(fieldName, term, ARRAY_ORDER_INLINE_NULL)));
                }
            }
        }
    }

    public void testChecksCircuitBreakerWhenReaderOpened() throws IOException {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                addSingleValueDoc(writer, fieldName, "hello");
                addSingleValueDoc(writer, fieldName, "world");
                try (IndexReader reader = writer.getReader()) {
                    // The real trip path (child breaker -> parent real-heap sampling) cannot be triggered deterministically from a unit
                    // test, so we substitute a breaker that always trips to verify the scanning query consults it and reserves the decode
                    // buffer size.
                    AtomicLong checkpointedBytes = new AtomicLong(-1);
                    CircuitBreaker breaker = new NoopCircuitBreaker("test") {
                        @Override
                        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                            checkpointedBytes.set(bytes);
                            throw new CircuitBreakingException("test trip", Durability.TRANSIENT);
                        }
                    };
                    ContextIndexSearcher searcher = new ContextIndexSearcher(
                        reader,
                        IndexSearcher.getDefaultSimilarity(),
                        IndexSearcher.getDefaultQueryCache(),
                        IndexSearcher.getDefaultQueryCachingPolicy(),
                        true
                    );
                    searcher.setCircuitBreaker(breaker);

                    Query present = new ScanningBinaryDocValuesTermQuery(fieldName, new BytesRef("hello"), SEPARATE_COUNT);
                    expectThrows(CircuitBreakingException.class, () -> searcher.count(present));
                    // The decode buffer is reserved up front, sized from the reader, before any buffer is allocated.
                    assertEquals(BinaryDocValuesScanCost.estimateDecodeBytes(fieldName, reader), checkpointedBytes.get());

                    // A field absent from the segment opens no binary doc values reader, so the checkpoint must not fire.
                    checkpointedBytes.set(-1);
                    Query absent = new ScanningBinaryDocValuesTermQuery("missing", new BytesRef("hello"), SEPARATE_COUNT);
                    assertEquals(0, searcher.count(absent));
                    assertEquals(-1L, checkpointedBytes.get());

                    // With no breaker configured the query runs normally.
                    searcher.setCircuitBreaker(null);
                    assertEquals(1, searcher.count(present));
                }
            }
        }
    }

    public void testEqualsAndHashCode() {
        ScanningBinaryDocValuesTermQuery q1 = new ScanningBinaryDocValuesTermQuery("field", new BytesRef("term"), SEPARATE_COUNT);
        ScanningBinaryDocValuesTermQuery q2 = new ScanningBinaryDocValuesTermQuery("field", new BytesRef("term"), SEPARATE_COUNT);
        ScanningBinaryDocValuesTermQuery q3 = new ScanningBinaryDocValuesTermQuery("other", new BytesRef("term"), SEPARATE_COUNT);
        ScanningBinaryDocValuesTermQuery q4 = new ScanningBinaryDocValuesTermQuery("field", new BytesRef("other"), SEPARATE_COUNT);

        assertEquals(q1, q2);
        assertEquals(q1.hashCode(), q2.hashCode());
        assertNotEquals(q1, q3);
        assertNotEquals(q1, q4);
    }

    public void testNoBinaryDocValuesOpenedDuringPlanning() throws IOException {
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                addSingleValueDoc(writer, "field", "hello");
                try (DirectoryReader reader = forbidBinaryDvOpenReader(writer.getReader())) {
                    final IndexSearcher searcher = new IndexSearcher(reader);
                    final Weight weight = new ScanningBinaryDocValuesTermQuery("field", new BytesRef("hello"), SEPARATE_COUNT).createWeight(
                        searcher,
                        ScoreMode.COMPLETE_NO_SCORES,
                        1f
                    );
                    for (LeafReaderContext ctx : reader.leaves()) {
                        weight.scorerSupplier(ctx);
                    }
                }
            }
        }
    }

    private static DirectoryReader forbidBinaryDvOpenReader(DirectoryReader reader) throws IOException {
        return new FilterDirectoryReader(reader, new FilterDirectoryReader.SubReaderWrapper() {
            @Override
            public LeafReader wrap(LeafReader leaf) {
                return new FilterLeafReader(leaf) {
                    @Override
                    public BinaryDocValues getBinaryDocValues(String field) {
                        throw new AssertionError(
                            "getBinaryDocValues() must not be called during scorerSupplier() (planning phase);"
                                + " defer reader construction to ScorerSupplier#get(). field=["
                                + field
                                + "]"
                        );
                    }

                    @Override
                    public IndexReader.CacheHelper getCoreCacheHelper() {
                        return null;
                    }

                    @Override
                    public IndexReader.CacheHelper getReaderCacheHelper() {
                        return null;
                    }
                };
            }
        }) {
            @Override
            protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
                return in;
            }

            @Override
            public IndexReader.CacheHelper getReaderCacheHelper() {
                return null;
            }
        };
    }

    static void addSingleValueDoc(RandomIndexWriter writer, String fieldName, String value) throws IOException {
        Document document = new Document();
        var field = new MultiValuedBinaryDocValuesField.SeparateCount(
            fieldName,
            MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE
        );
        field.add(new BytesRef(value.getBytes(StandardCharsets.UTF_8)));
        var countField = NumericDocValuesField.indexedField(fieldName + ".counts", 1);
        document.add(field);
        document.add(countField);
        writer.addDocument(document);
    }

    static void addMultiValueDoc(RandomIndexWriter writer, String fieldName, String... values) throws IOException {
        Document document = new Document();
        var field = new MultiValuedBinaryDocValuesField.SeparateCount(
            fieldName,
            MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE
        );
        for (String value : values) {
            field.add(new BytesRef(value.getBytes(StandardCharsets.UTF_8)));
        }
        var countField = NumericDocValuesField.indexedField(fieldName + ".counts", field.count());
        document.add(field);
        document.add(countField);
        writer.addDocument(document);
    }

    static void addArrayOrderDoc(RandomIndexWriter writer, String fieldName, String... values) throws IOException {
        LuceneDocument document = new LuceneDocument();
        if (values.length == 1) {
            MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordSingleValue(document, fieldName, new BytesRef(values[0]));
        } else {
            for (String value : values) {
                MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordValue(document, fieldName, new BytesRef(value));
            }
        }
        writer.addDocument(document);
    }

    /** Records a leading {@code null} slot followed by {@code values}, in document order. */
    static void addArrayOrderDocWithNull(RandomIndexWriter writer, String fieldName, String... values) throws IOException {
        LuceneDocument document = new LuceneDocument();
        MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordNull(document, fieldName);
        for (String value : values) {
            MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordValue(document, fieldName, new BytesRef(value));
        }
        writer.addDocument(document);
    }

    static RandomIndexWriter newRandomIndexWriter(Directory dir) throws IOException {
        IndexWriterConfig iwc = newIndexWriterConfig();
        iwc.setCodec(TestUtil.alwaysDocValuesFormat(new ES819TSDBDocValuesFormat()));
        return new RandomIndexWriter(random(), dir, iwc);
    }
}
