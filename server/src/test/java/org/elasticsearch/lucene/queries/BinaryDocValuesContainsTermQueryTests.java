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
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicLong;

import static org.elasticsearch.index.mapper.BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL;
import static org.elasticsearch.index.mapper.BinaryDocValuesFormat.SEPARATE_COUNT;
import static org.elasticsearch.lucene.queries.BinaryDocValuesContainsTermQuery.contains;

public class BinaryDocValuesContainsTermQueryTests extends ESTestCase {

    public void testArrayOrderInlineNull() throws Exception {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = ArrayOrderInlineNullTestUtils.newWriter(dir)) {
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, "alpha", null, "beta"); // multi-value; "beta" contains "et"
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, (String) null);          // all-null, immediately before a match
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, "beta");                  // single value; contains "et"
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, "xa", "bz");              // boundary bait, see below
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    // A multi-valued doc is present, so the maxValue<=1 gate disables the whole-blob tryContainsIterator and the per-value
                    // decode fallback runs. "et" is contained by "beta" in the multi-value and single-value docs; the all-null doc that
                    // immediately precedes the single-value "beta" doc must not be matched.
                    assertEquals(
                        2,
                        searcher.count(new BinaryDocValuesContainsTermQuery(fieldName, new BytesRef("et"), ARRAY_ORDER_INLINE_NULL))
                    );
                    // The bytes {'a', 0x03, 'b'} appear contiguously in the raw multi-value blob of ["xa","bz"] (the 0x03 is the length
                    // prefix of "bz"), so a whole-blob scan would falsely match. Per-value decoding tests "xa" and "bz" individually and
                    // correctly finds no match — guarding that the gate routes multi-value contains away from the raw-blob fast path.
                    var framingTerm = new BinaryDocValuesContainsTermQuery(
                        fieldName,
                        new BytesRef(new byte[] { 'a', 0x03, 'b' }),
                        ARRAY_ORDER_INLINE_NULL
                    );
                    assertEquals(0, searcher.count(framingTerm));
                }
            }
        }
    }

    public void testContainsExactMatch() {
        BytesRef value = new BytesRef("foobar");
        BytesRef term = new BytesRef("foobar");
        assertTrue(contains(value, term));
    }

    public void testContainsPrefix() {
        BytesRef value = new BytesRef("foobar");
        BytesRef term = new BytesRef("foo");
        assertTrue(contains(value, term));
    }

    public void testContainsSuffix() {
        BytesRef value = new BytesRef("foobar");
        BytesRef term = new BytesRef("bar");
        assertTrue(contains(value, term));
    }

    public void testContainsMiddle() {
        BytesRef value = new BytesRef("foobar");
        BytesRef term = new BytesRef("oob");
        assertTrue(contains(value, term));
    }

    public void testContainsSingleChar() {
        BytesRef value = new BytesRef("foobar");
        BytesRef term = new BytesRef("b");
        assertTrue(contains(value, term));
    }

    public void testContainsNoMatch() {
        BytesRef value = new BytesRef("foobar");
        BytesRef term = new BytesRef("baz");
        assertFalse(contains(value, term));
    }

    public void testContainsTermLongerThanValue() {
        BytesRef value = new BytesRef("foo");
        BytesRef term = new BytesRef("foobar");
        assertFalse(contains(value, term));
    }

    public void testContainsEmptyValue() {
        BytesRef value = new BytesRef("");
        BytesRef term = new BytesRef("foo");
        assertFalse(contains(value, term));
    }

    public void testWithOffset() {
        byte[] bytes = "1234567890research".getBytes(StandardCharsets.UTF_8);
        BytesRef value = new BytesRef(bytes.length + 10);
        System.arraycopy(bytes, 0, value.bytes, 10, bytes.length);
        value.length = bytes.length;
        value.offset = 10;
        BytesRef term = new BytesRef("search");
        assertTrue(contains(value, term));
    }

    public void testWithTermOffset() {
        BytesRef value = new BytesRef("research");
        BytesRef term = new BytesRef();
        term.bytes = "1234567890search".getBytes(StandardCharsets.UTF_8);
        term.offset = 10; // skip "1234567890"
        term.length = "search".getBytes(StandardCharsets.UTF_8).length;
        assertTrue(contains(value, term));
    }

    public void testMultiByteUtf8() {
        BytesRef value = new BytesRef("Ω≈ç√∫");
        BytesRef term = new BytesRef("≈ç√");
        assertTrue(contains(value, term));
    }

    public void testRandomUtf8() {
        var left = randomRealisticUnicodeOfCodepointLength(between(0, 20));
        var middle = randomRealisticUnicodeOfCodepointLength(between(1, 20));
        var right = randomRealisticUnicodeOfCodepointLength(between(0, 20));
        var full = left + middle + right;
        BytesRef value = new BytesRef(full);
        BytesRef term = new BytesRef(middle);
        assertTrue(contains(value, term));
    }

    public void testSameAsStringContains() {
        var left = randomRealisticUnicodeOfCodepointLength(between(0, 20));
        var middle = randomRealisticUnicodeOfCodepointLength(between(1, 20));
        var right = randomRealisticUnicodeOfCodepointLength(between(0, 20));
        var full = randomBoolean() ? left + middle + right : left + right;
        BytesRef value = new BytesRef(full);
        BytesRef term = new BytesRef(middle);
        assertEquals(full.contains(middle), contains(value, term));
    }

    public void testSingleValued() throws Exception {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                // doc 0: "elasticsearch" -> contains "search"
                addSingleValueDoc(writer, fieldName, "elasticsearch");
                // doc 1: "kibana" -> does not contain "search"
                addSingleValueDoc(writer, fieldName, "kibana");
                // doc 2: "research" -> contains "search"
                addSingleValueDoc(writer, fieldName, "research");
                // doc 3: "logstash" -> does not contain "search"
                addSingleValueDoc(writer, fieldName, "logstash");
                // doc 4: "searching" -> contains "search"
                addSingleValueDoc(writer, fieldName, "searching");

                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = new BinaryDocValuesContainsTermQuery(fieldName, new BytesRef("search"), SEPARATE_COUNT);
                    assertEquals(3, searcher.count(query));
                }
            }
        }
    }

    public void testMultiValued() throws Exception {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                // doc 0: ["hello", "world"] -> "world" does not contain "ell", "hello" does
                addMultiValueDoc(writer, fieldName, "hello", "world");
                // doc 1: ["foo", "bar"] -> neither contains "ell"
                addMultiValueDoc(writer, fieldName, "foo", "bar");
                // doc 2: ["wellcome", "to"] -> "wellcome" contains "ell"
                addMultiValueDoc(writer, fieldName, "wellcome", "to");
                // doc 3: ["abc"] -> does not contain "ell"
                addSingleValueDoc(writer, fieldName, "abc");

                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = new BinaryDocValuesContainsTermQuery(fieldName, new BytesRef("ell"), SEPARATE_COUNT);
                    assertEquals(2, searcher.count(query));
                }
            }
        }
    }

    public void testNoField() throws IOException {
        String fieldName = "field";

        // no field in index
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                writer.addDocument(new Document());
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = new BinaryDocValuesContainsTermQuery(fieldName, new BytesRef("test"), SEPARATE_COUNT);
                    assertEquals(0, searcher.count(query));
                }
            }
        }

        // no field in one segment
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                addSingleValueDoc(writer, fieldName, "testing");
                writer.commit();
                writer.addDocument(new Document());
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = new BinaryDocValuesContainsTermQuery(fieldName, new BytesRef("test"), SEPARATE_COUNT);
                    assertEquals(1, searcher.count(query));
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
                addMultiValueDoc(writer, fieldName, "foo", "bar");

                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = new BinaryDocValuesContainsTermQuery(fieldName, new BytesRef("xyz"), SEPARATE_COUNT);
                    assertEquals(0, searcher.count(query));
                }
            }
        }
    }

    public void testChecksCircuitBreakerWhenReaderOpened() throws IOException {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                addSingleValueDoc(writer, fieldName, "elasticsearch");
                addSingleValueDoc(writer, fieldName, "kibana");
                try (IndexReader reader = writer.getReader()) {
                    // The real trip path (child breaker -> parent real-heap sampling) cannot be triggered deterministically from a unit
                    // test, so we substitute a breaker that always trips to verify the contains query consults it and reserves the decode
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

                    Query present = new BinaryDocValuesContainsTermQuery(fieldName, new BytesRef("search"), SEPARATE_COUNT);
                    expectThrows(CircuitBreakingException.class, () -> searcher.count(present));
                    // The decode buffer is reserved up front, sized from the reader, before any buffer is allocated.
                    assertEquals(BinaryDocValuesScanCost.estimateDecodeBytes(fieldName, reader), checkpointedBytes.get());

                    // A field absent from the segment opens no binary doc values reader, so the checkpoint must not fire.
                    checkpointedBytes.set(-1);
                    Query absent = new BinaryDocValuesContainsTermQuery("missing", new BytesRef("search"), SEPARATE_COUNT);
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
        BinaryDocValuesContainsTermQuery q1 = new BinaryDocValuesContainsTermQuery("field", new BytesRef("term"), SEPARATE_COUNT);
        BinaryDocValuesContainsTermQuery q2 = new BinaryDocValuesContainsTermQuery("field", new BytesRef("term"), SEPARATE_COUNT);
        BinaryDocValuesContainsTermQuery q3 = new BinaryDocValuesContainsTermQuery("other", new BytesRef("term"), SEPARATE_COUNT);
        BinaryDocValuesContainsTermQuery q4 = new BinaryDocValuesContainsTermQuery("field", new BytesRef("other"), SEPARATE_COUNT);

        assertEquals(q1, q2);
        assertEquals(q1.hashCode(), q2.hashCode());
        assertNotEquals(q1, q3);
        assertNotEquals(q1, q4);
    }

    public void testNoBinaryDocValuesOpenedDuringPlanning() throws IOException {
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = newRandomIndexWriter(dir)) {
                addSingleValueDoc(writer, "field", "hello");
                try (DirectoryReader reader = forbidBinaryDvOpenReader(writer.getReader())) {
                    final IndexSearcher searcher = new IndexSearcher(reader);
                    final Weight weight = new BinaryDocValuesContainsTermQuery("field", new BytesRef("hello"), SEPARATE_COUNT).createWeight(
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

    private static void addSingleValueDoc(RandomIndexWriter writer, String fieldName, String value) throws IOException {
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

    private static void addMultiValueDoc(RandomIndexWriter writer, String fieldName, String... values) throws IOException {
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

    private static RandomIndexWriter newRandomIndexWriter(Directory dir) throws IOException {
        IndexWriterConfig iwc = newIndexWriterConfig();
        iwc.setCodec(TestUtil.alwaysDocValuesFormat(new ES819TSDBDocValuesFormat()));
        return new RandomIndexWriter(random(), dir, iwc);
    }

}
