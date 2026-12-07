/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.lucene.queries;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.elasticsearch.index.mapper.BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL;
import static org.elasticsearch.index.mapper.BinaryDocValuesFormat.SEPARATE_COUNT;

public class BinaryDocValuesLengthQueryTests extends ESTestCase {

    public void testArrayOrderInlineNull() throws Exception {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = ArrayOrderInlineNullTestUtils.newWriter(dir)) {
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, "", null, "ab"); // empty string + null + 2-char value
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, (String) null);   // all-null, immediately before an empty-string
                                                                                          // doc
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, "");              // single empty-string value
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName);                  // empty array
                ArrayOrderInlineNullTestUtils.addDoc(writer, fieldName, "xyz");           // single 3-char value
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    // length 0 matches the empty string in the multi-value doc and the single empty-string doc, but never the all-null
                    // slot (null is distinct from the empty string) — including the all-null doc that immediately precedes it.
                    assertEquals(2, searcher.count(new BinaryDocValuesLengthQuery(fieldName, 0, ARRAY_ORDER_INLINE_NULL)));
                    // length 3 matches only "xyz".
                    assertEquals(1, searcher.count(new BinaryDocValuesLengthQuery(fieldName, 3, ARRAY_ORDER_INLINE_NULL)));
                }
            }
        }
    }

    public void testSingleValued() throws Exception {
        String fieldName = "field";
        int numDocs = randomIntBetween(1, 100);
        List<BytesRef> values = new ArrayList<>();
        int[] lengthToCount = new int[11];
        for (int i = 0; i < numDocs; i++) {
            var val = new BytesRef(randomAlphaOfLength(between(0, 10)));
            values.add(val);
            lengthToCount[val.length]++;
        }

        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                for (var val : values) {
                    Document document = new Document();
                    document.add(new BinaryDocValuesField("field", val));
                    writer.addDocument(document);
                }

                // search
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    for (int len = 0; len <= 10; len++) {
                        long numMatches = searcher.count(new BinaryDocValuesLengthQuery(fieldName, len, SEPARATE_COUNT));
                        assertEquals(lengthToCount[len], numMatches);
                    }
                }
            }
        }
    }

    public void testMultiValueFieldWithOneValue() throws Exception {
        String fieldName = "field";
        int numDocs = randomIntBetween(1, 100);
        List<BytesRef> values = new ArrayList<>();
        int[] lengthToCount = new int[11];
        for (int i = 0; i < numDocs; i++) {
            var val = new BytesRef(randomAlphaOfLength(between(0, 10)));
            values.add(val);
            lengthToCount[val.length]++;
        }

        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                for (var val : values) {
                    Document document = new Document();
                    var field = new MultiValuedBinaryDocValuesField.SeparateCount(
                        "field",
                        MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE
                    );
                    field.add(val);
                    var countField = NumericDocValuesField.indexedField("field.counts", 1);
                    document.add(field);
                    document.add(countField);
                    writer.addDocument(document);
                }

                // search
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    for (int len = 0; len <= 10; len++) {
                        long numMatches = searcher.count(new BinaryDocValuesLengthQuery(fieldName, len, SEPARATE_COUNT));
                        assertEquals(lengthToCount[len], numMatches);
                    }
                }
            }
        }
    }

    public void testMultiValued() throws Exception {
        String fieldName = "field";
        int numDocs = randomIntBetween(1, 100);
        List<List<BytesRef>> values = new ArrayList<>();
        int[] lengthToCount = new int[11];
        for (int i = 0; i < numDocs; i++) {
            int numValues = randomIntBetween(1, 5);
            var valuesForDoc = new ArrayList<BytesRef>();
            Set<Integer> lengths = new HashSet<>();
            values.add(valuesForDoc);
            for (int j = 0; j < numValues; j++) {
                var val = new BytesRef(randomAlphaOfLength(between(0, 10)));
                valuesForDoc.add(val);
                lengths.add(val.length);
            }

            // only increment any length once for a given doc
            for (var length : lengths) {
                lengthToCount[length]++;
            }
        }

        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                for (var valuesForDoc : values) {
                    Document document = new Document();
                    var field = new MultiValuedBinaryDocValuesField.SeparateCount(
                        "field",
                        MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE
                    );
                    for (var val : valuesForDoc) {
                        field.add(val);
                    }
                    var countField = NumericDocValuesField.indexedField("field.counts", field.count());
                    document.add(field);
                    document.add(countField);
                    writer.addDocument(document);
                }

                // search
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    for (int len = 0; len <= 10; len++) {
                        long numMatches = searcher.count(new BinaryDocValuesLengthQuery(fieldName, len, SEPARATE_COUNT));
                        assertEquals(lengthToCount[len], numMatches);
                    }
                }
            }
        }
    }

    public void testChecksCircuitBreakerWhenReaderOpened() throws IOException {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                Document document = new Document();
                var field = new MultiValuedBinaryDocValuesField.SeparateCount(
                    fieldName,
                    MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE
                );
                field.add(new BytesRef("a".getBytes(StandardCharsets.UTF_8)));
                document.add(field);
                document.add(NumericDocValuesField.indexedField(fieldName + ".counts", 1));
                writer.addDocument(document);
                try (IndexReader reader = writer.getReader()) {
                    // The real trip path (child breaker -> parent real-heap sampling) cannot be triggered deterministically from a unit
                    // test, so we substitute a breaker that always trips to verify the length query consults it and reserves the decode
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

                    Query present = new BinaryDocValuesLengthQuery(fieldName, 1, SEPARATE_COUNT);
                    expectThrows(CircuitBreakingException.class, () -> searcher.count(present));
                    // The decode buffer is reserved up front, sized from the reader that will decode, before any buffer is allocated.
                    assertTrue("the decode buffer must be reserved", checkpointedBytes.get() > 0L);

                    // A field absent from the segment opens no binary doc values reader, so the checkpoint must not fire.
                    checkpointedBytes.set(-1);
                    Query absent = new BinaryDocValuesLengthQuery("missing", 1, SEPARATE_COUNT);
                    assertEquals(0, searcher.count(absent));
                    assertEquals(-1L, checkpointedBytes.get());

                    // With no breaker configured the query runs normally.
                    searcher.setCircuitBreaker(null);
                    assertEquals(1, searcher.count(present));
                }
            }
        }
    }

    /**
     * The decode reservation of a leaf must be released when the leaf finishes, also when nothing
     * else in the request has set up the leaf accounting, or the reservations of every leaf would
     * pile up on the breaker until the searcher closes.
     */
    public void testDecodeReservationIsReleasedWhenLeafFinishes() throws IOException {
        String fieldName = "field";
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                int leaves = randomIntBetween(2, 5);
                for (int i = 0; i < leaves; i++) {
                    Document document = new Document();
                    var field = new MultiValuedBinaryDocValuesField.SeparateCount(
                        fieldName,
                        MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE
                    );
                    field.add(new BytesRef("a".getBytes(StandardCharsets.UTF_8)));
                    document.add(field);
                    document.add(NumericDocValuesField.indexedField(fieldName + ".counts", 1));
                    writer.addDocument(document);
                    writer.commit();
                }
                try (IndexReader reader = writer.getReader()) {
                    AtomicLong used = new AtomicLong();
                    AtomicLong reserved = new AtomicLong();
                    CircuitBreaker breaker = new NoopCircuitBreaker("test") {
                        @Override
                        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                            used.addAndGet(bytes);
                            reserved.addAndGet(bytes);
                        }

                        @Override
                        public void addWithoutBreaking(long bytes) {
                            used.addAndGet(bytes);
                        }

                        @Override
                        public long getUsed() {
                            return used.get();
                        }
                    };
                    ContextIndexSearcher searcher = new ContextIndexSearcher(
                        reader,
                        IndexSearcher.getDefaultSimilarity(),
                        null, // no query cache, so nothing else creates the leaf accounting
                        IndexSearcher.getDefaultQueryCachingPolicy(),
                        true
                    );
                    searcher.setCircuitBreaker(breaker);

                    assertEquals(leaves, searcher.count(new BinaryDocValuesLengthQuery(fieldName, 1, SEPARATE_COUNT)));

                    assertTrue("every leaf must have reserved its decode buffer", reserved.get() > 0L);
                    assertEquals("the reservations must be released once the leaves are done", 0L, used.get());
                }
            }
        }
    }

    public void testNoBinaryDocValuesOpenedDuringPlanning() throws IOException {
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                final Document document = new Document();
                document.add(new BinaryDocValuesField("field", new BytesRef("hello")));
                writer.addDocument(document);
                try (DirectoryReader reader = forbidBinaryDvOpenReader(writer.getReader())) {
                    final IndexSearcher searcher = new IndexSearcher(reader);
                    final Weight weight = new BinaryDocValuesLengthQuery("field", 5, SEPARATE_COUNT).createWeight(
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

    public void testNoField() throws IOException {
        String fieldName = "field";

        // no field in index
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                writer.addDocument(new Document());
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = new BinaryDocValuesLengthQuery(fieldName, 1, SEPARATE_COUNT);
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
                var countField = NumericDocValuesField.indexedField("field.counts", 1);
                document.add(field);
                document.add(countField);

                writer.addDocument(document);
                writer.commit();
                writer.addDocument(new Document());
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = new BinaryDocValuesLengthQuery(fieldName, 1, SEPARATE_COUNT);
                    assertEquals(1, searcher.count(query));
                }
            }
        }
    }

}
