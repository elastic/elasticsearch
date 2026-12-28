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
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.TrackingCircuitBreaker;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.index.mapper.RangeFieldMapper;
import org.elasticsearch.index.mapper.RangeType;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.List;

import static java.util.Collections.singleton;
import static org.elasticsearch.lucene.queries.BinaryDocValuesRangeQuery.QueryType.CONTAINS;
import static org.elasticsearch.lucene.queries.BinaryDocValuesRangeQuery.QueryType.CROSSES;
import static org.elasticsearch.lucene.queries.BinaryDocValuesRangeQuery.QueryType.INTERSECTS;
import static org.elasticsearch.lucene.queries.BinaryDocValuesRangeQuery.QueryType.WITHIN;
import static org.hamcrest.Matchers.greaterThan;

public class BinaryDocValuesRangeQueryTests extends ESTestCase {

    public void testBasics() throws Exception {
        String fieldName = "long_field";
        RangeType rangeType = RangeType.LONG;
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                // intersects (within)
                Document document = new Document();
                BytesRef encodedRange = rangeType.encodeRanges(singleton(new RangeFieldMapper.Range(rangeType, -10L, 9L, true, true)));
                document.add(new BinaryDocValuesField(fieldName, encodedRange));
                writer.addDocument(document);

                // intersects (crosses)
                document = new Document();
                encodedRange = rangeType.encodeRanges(singleton(new RangeFieldMapper.Range(rangeType, 10L, 20L, true, true)));
                document.add(new BinaryDocValuesField(fieldName, encodedRange));
                writer.addDocument(document);

                // intersects (contains, crosses)
                document = new Document();
                encodedRange = rangeType.encodeRanges(singleton(new RangeFieldMapper.Range(rangeType, -20L, 30L, true, true)));
                document.add(new BinaryDocValuesField(fieldName, encodedRange));
                writer.addDocument(document);

                // intersects (within)
                document = new Document();
                encodedRange = rangeType.encodeRanges(singleton(new RangeFieldMapper.Range(rangeType, -11L, 1L, true, true)));
                document.add(new BinaryDocValuesField(fieldName, encodedRange));
                writer.addDocument(document);

                // intersects (crosses)
                document = new Document();
                encodedRange = rangeType.encodeRanges(singleton(new RangeFieldMapper.Range(rangeType, 12L, 15L, true, true)));
                document.add(new BinaryDocValuesField(fieldName, encodedRange));
                writer.addDocument(document);

                // disjoint
                document = new Document();
                encodedRange = rangeType.encodeRanges(singleton(new RangeFieldMapper.Range(rangeType, -122L, -115L, true, true)));
                document.add(new BinaryDocValuesField(fieldName, encodedRange));
                writer.addDocument(document);

                // intersects (crosses)
                document = new Document();
                encodedRange = rangeType.encodeRanges(singleton(new RangeFieldMapper.Range(rangeType, Long.MIN_VALUE, -11L, true, true)));
                document.add(new BinaryDocValuesField(fieldName, encodedRange));
                writer.addDocument(document);

                // equal (within, contains, intersects)
                document = new Document();
                encodedRange = rangeType.encodeRanges(singleton(new RangeFieldMapper.Range(rangeType, -11L, 15L, true, true)));
                document.add(new BinaryDocValuesField(fieldName, encodedRange));
                writer.addDocument(document);

                // intersects, within
                document = new Document();
                encodedRange = rangeType.encodeRanges(singleton(new RangeFieldMapper.Range(rangeType, 5L, 10L, true, true)));
                document.add(new BinaryDocValuesField(fieldName, encodedRange));
                writer.addDocument(document);

                // search
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = rangeType.dvRangeQuery(fieldName, INTERSECTS, -11L, 15L, true, true);
                    assertEquals(8, searcher.count(query));
                    query = rangeType.dvRangeQuery(fieldName, WITHIN, -11L, 15L, true, true);
                    assertEquals(5, searcher.count(query));
                    query = rangeType.dvRangeQuery(fieldName, CONTAINS, -11L, 15L, true, true);
                    assertEquals(2, searcher.count(query));
                    query = rangeType.dvRangeQuery(fieldName, CROSSES, -11L, 15L, true, true);
                    assertEquals(3, searcher.count(query));

                    // test includeFrom = false and includeTo = false
                    query = rangeType.dvRangeQuery(fieldName, INTERSECTS, -11L, 15L, false, false);
                    assertEquals(7, searcher.count(query));
                    query = rangeType.dvRangeQuery(fieldName, WITHIN, -11L, 15L, false, false);
                    assertEquals(2, searcher.count(query));
                    query = rangeType.dvRangeQuery(fieldName, CONTAINS, -11L, 15L, false, false);
                    assertEquals(2, searcher.count(query));
                    query = rangeType.dvRangeQuery(fieldName, CROSSES, -11L, 15L, false, false);
                    assertEquals(5, searcher.count(query));
                }
            }
        }
    }

    /**
     * A scan reserves what the reader says it decodes into, or the default estimate if it does not say, and gives it back when
     * the leaf is done. A segment without the field reserves nothing.
     */
    public void testScanReservesTheReadersEstimateAndReleasesIt() throws IOException {
        String fieldName = "long_field";
        RangeType rangeType = RangeType.LONG;
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, newIndexWriterConfig())) {
                for (int i = 0; i < between(1, 50); i++) {
                    BytesRef encoded = rangeType.encodeRanges(
                        singleton(new RangeFieldMapper.Range(rangeType, (long) i, i + 10L, true, true))
                    );
                    Document document = new Document();
                    document.add(new BinaryDocValuesField(fieldName, encoded));
                    writer.addDocument(document);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                BinaryDocValues values = reader.leaves().get(0).reader().getBinaryDocValues(fieldName);
                long expected = values instanceof BytesChargeable chargeable
                    ? chargeable.bytesToCharge()
                    : TrackingBinaryDocValues.ESTIMATED_SIZE;
                TrackingCircuitBreaker breaker = new TrackingCircuitBreaker();
                try (ContextIndexSearcher searcher = searcherWith(reader, breaker)) {
                    assertThat(searcher.count(rangeType.dvRangeQuery(fieldName, INTERSECTS, 0L, 5L, true, true)), greaterThan(0));
                    assertEquals("the reader's own estimate is reserved", expected, breaker.peak());
                    assertEquals("and released once the leaf is done", 0L, breaker.getUsed());

                    breaker = new TrackingCircuitBreaker();
                    searcher.setCircuitBreaker(breaker);
                    searcher.count(rangeType.dvRangeQuery("absent", INTERSECTS, 0L, 5L, true, true));
                    assertEquals(0L, breaker.peak());
                }

                // Outside a search the leaf is not released, so this uses a breaker of its own.
                TrackingCircuitBreaker unreleased = new TrackingCircuitBreaker();
                try (ContextIndexSearcher searcher = searcherWith(reader, unreleased)) {
                    Query range = rangeType.dvRangeQuery(fieldName, INTERSECTS, 0L, 5L, true, true);
                    ScorerSupplier supplier = searcher.createWeight(searcher.rewrite(range), ScoreMode.COMPLETE_NO_SCORES, 1f)
                        .scorerSupplier(reader.leaves().get(0));
                    assertNotNull(supplier);
                    assertEquals("making the supplier reserves nothing", 0L, unreleased.peak());
                    supplier.get(Long.MAX_VALUE);
                    assertEquals("using it reserves the estimate", expected, unreleased.peak());
                }
            }
        }
    }

    private static ContextIndexSearcher searcherWith(IndexReader reader, TrackingCircuitBreaker breaker) throws IOException {
        ContextIndexSearcher searcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            null,
            IndexSearcher.getDefaultQueryCachingPolicy(),
            false
        );
        searcher.setCircuitBreaker(breaker);
        return searcher;
    }

    public void testNoField() throws IOException {
        String fieldName = "long_field";
        RangeType rangeType = RangeType.LONG;

        // no field in index
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                writer.addDocument(new Document());
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = rangeType.dvRangeQuery(fieldName, INTERSECTS, -1L, 1L, true, true);
                    assertEquals(0, searcher.count(query));
                }
            }
        }

        // no field in segment
        try (Directory dir = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                // intersects (within)
                Document document = new Document();
                BytesRef encodedRange = rangeType.encodeRanges(singleton(new RangeFieldMapper.Range(rangeType, 0L, 0L, true, true)));
                document.add(new BinaryDocValuesField(fieldName, encodedRange));
                writer.addDocument(document);
                writer.commit();
                writer.addDocument(new Document());
                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Query query = rangeType.dvRangeQuery(fieldName, INTERSECTS, -1L, 1L, true, true);
                    assertEquals(1, searcher.count(query));
                }
            }
        }
    }

    /**
     * Strict columnar indices store a document's ranges in source order. A document matches whichever of its ranges matches, even
     * when that range is stored last and sorts before the first.
     */
    public void testMultipleRangesInSourceOrder() throws IOException {
        for (RangeType rangeType : RangeType.values()) {
            String fieldName = "field";
            try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                Document document = new Document();
                BytesRef encoded = rangeType.encodeRangesInOrder(
                    List.of(range(rangeType, 20, 30), range(rangeType, 40, 50), range(rangeType, 1, 5))
                );
                document.add(new BinaryDocValuesField(fieldName, encoded));
                writer.addDocument(document);

                document = new Document();
                encoded = rangeType.encodeRangesInOrder(List.of(range(rangeType, 100, 110), range(rangeType, 60, 70)));
                document.add(new BinaryDocValuesField(fieldName, encoded));
                writer.addDocument(document);

                try (IndexReader reader = writer.getReader()) {
                    IndexSearcher searcher = newSearcher(reader);
                    Object zero = value(rangeType, 0);
                    Object six = value(rangeType, 6);
                    assertEquals(rangeType.name, 1, searcher.count(rangeType.dvRangeQuery(fieldName, INTERSECTS, zero, six, true, true)));
                    assertEquals(rangeType.name, 1, searcher.count(rangeType.dvRangeQuery(fieldName, WITHIN, zero, six, true, true)));
                    Object two = value(rangeType, 2);
                    Object four = value(rangeType, 4);
                    assertEquals(rangeType.name, 1, searcher.count(rangeType.dvRangeQuery(fieldName, CONTAINS, two, four, true, true)));
                }
            }
        }
    }

    private static RangeFieldMapper.Range range(RangeType rangeType, int from, int to) {
        return new RangeFieldMapper.Range(rangeType, value(rangeType, from), value(rangeType, to), true, true);
    }

    private static Object value(RangeType rangeType, int value) {
        return switch (rangeType) {
            case LONG, DATE -> (long) value;
            case INTEGER -> value;
            case DOUBLE -> (double) value;
            case FLOAT -> (float) value;
            case IP -> InetAddresses.forString("10.0.0." + value);
        };
    }

    /**
     * The description must name the query's own field and relation regardless of the default field passed to
     * {@link Query#toString(String)}, since {@code _explanation} and profile output use {@link Query#toString()}.
     */
    public void testToString() {
        Query query = RangeType.LONG.dvRangeQuery("long_field", WITHIN, 1L, 10L, true, true);
        String expected = "BinaryDocValuesRangeQuery(fieldName=long_field,queryType=WITHIN,from=1,to=10)";
        assertEquals(expected, query.toString());
        assertEquals(expected, query.toString("long_field"));
        assertEquals(expected, query.toString("other_field"));
    }
}
