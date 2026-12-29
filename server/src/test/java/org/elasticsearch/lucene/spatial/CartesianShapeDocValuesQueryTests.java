/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.spatial;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.ShapeField;
import org.apache.lucene.document.XYShape;
import org.apache.lucene.geo.XYPolygon;
import org.apache.lucene.geo.XYRectangle;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SerialMergeScheduler;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.search.CheckHits;
import org.apache.lucene.tests.search.QueryUtils;
import org.elasticsearch.common.breaker.TrackingCircuitBreaker;
import org.elasticsearch.common.geo.LuceneGeometriesUtils;
import org.elasticsearch.common.geo.ShapeRelation;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.geo.ShapeTestUtils;
import org.elasticsearch.geo.XShapeTestUtil;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.ShapeIndexer;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.List;
import java.util.function.Function;

public class CartesianShapeDocValuesQueryTests extends ESTestCase {

    private static final String FIELD_NAME = "field";

    public void testEqualsAndHashcode() {
        XYPolygon polygon = LuceneGeometriesUtils.toXYPolygon(ShapeTestUtils.randomPolygon(false));
        Query q1 = new CartesianShapeDocValuesQuery(FIELD_NAME, GeometryDocValueFormat.V2, ShapeField.QueryRelation.INTERSECTS, polygon);
        Query q2 = new CartesianShapeDocValuesQuery(FIELD_NAME, GeometryDocValueFormat.V2, ShapeField.QueryRelation.INTERSECTS, polygon);
        QueryUtils.checkEqual(q1, q2);

        Query q3 = new CartesianShapeDocValuesQuery(
            FIELD_NAME + "x",
            GeometryDocValueFormat.V2,
            ShapeField.QueryRelation.INTERSECTS,
            polygon
        );
        QueryUtils.checkUnequal(q1, q3);

        XYRectangle rectangle = XShapeTestUtil.nextBox();
        Query q4 = new CartesianShapeDocValuesQuery(FIELD_NAME, GeometryDocValueFormat.V2, ShapeField.QueryRelation.INTERSECTS, rectangle);
        QueryUtils.checkUnequal(q1, q4);

        Query q5 = new CartesianShapeDocValuesQuery(
            FIELD_NAME,
            GeometryDocValueFormat.LEGACY,
            ShapeField.QueryRelation.INTERSECTS,
            polygon
        );
        QueryUtils.checkUnequal(q1, q5);
    }

    /**
     * Whichever the relation, a scan reserves what the reader says it decodes into, or the default estimate if it does not say, and
     * gives it back when the leaf is done. A segment without the field reserves nothing.
     */
    public void testScanReservesTheReadersEstimateAndReleasesIt() throws Exception {
        GeometryDocValueFormat format = randomFrom(GeometryDocValueFormat.values());
        try (Directory dir = newDirectory()) {
            try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
                CartesianShapeIndexer indexer = new CartesianShapeIndexer(FIELD_NAME);
                for (int i = 0; i < between(1, 20); i++) {
                    Geometry geometry = new org.elasticsearch.geometry.Point(i, i);
                    Document document = new Document();
                    List<IndexableField> fields = indexer.indexShape(geometry);
                    for (IndexableField field : fields) {
                        document.add(field);
                    }
                    BinaryShapeDocValuesField docVal = new BinaryShapeDocValuesField(FIELD_NAME, CoordinateEncoder.CARTESIAN, format);
                    docVal.add(fields, geometry);
                    document.add(docVal);
                    w.addDocument(document);
                }
                w.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                BinaryDocValues values = reader.leaves().get(0).reader().getBinaryDocValues(FIELD_NAME);
                long expected = values instanceof BytesChargeable chargeable
                    ? chargeable.bytesToCharge()
                    : TrackingBinaryDocValues.ESTIMATED_SIZE;
                XYRectangle rectangle = new XYRectangle(-10, 10, -10, 10);
                for (ShapeField.QueryRelation relation : ShapeField.QueryRelation.values()) {
                    TrackingCircuitBreaker breaker = new TrackingCircuitBreaker();
                    try (ContextIndexSearcher searcher = searcherWith(reader, breaker)) {
                        searcher.count(new CartesianShapeDocValuesQuery(FIELD_NAME, format, relation, rectangle));
                        assertEquals("the reader's own estimate is reserved: " + relation, expected, breaker.peak());
                        assertEquals("and released once the leaf is done: " + relation, 0L, breaker.getUsed());

                        breaker = new TrackingCircuitBreaker();
                        searcher.setCircuitBreaker(breaker);
                        searcher.count(new CartesianShapeDocValuesQuery("absent", format, relation, rectangle));
                        assertEquals(0L, breaker.peak());
                    }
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

    public void testEmptySegment() throws Exception {
        GeometryDocValueFormat format = randomFrom(GeometryDocValueFormat.values());
        IndexWriterConfig iwc = newIndexWriterConfig();
        // No merges
        iwc.setMergePolicy(NoMergePolicy.INSTANCE);
        Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, iwc);
        ShapeIndexer indexer = new CartesianShapeIndexer(FIELD_NAME);
        Geometry geometry = new org.elasticsearch.geometry.Point(0, 0);
        Document document = new Document();
        List<IndexableField> fields = indexer.indexShape(geometry);
        for (IndexableField field : fields) {
            document.add(field);
        }
        BinaryShapeDocValuesField docVal = new BinaryShapeDocValuesField(FIELD_NAME, CoordinateEncoder.CARTESIAN, format);
        docVal.add(fields, geometry);
        document.add(docVal);
        w.addDocument(document);
        w.flush();
        // add empty segment
        w.addDocument(new Document());
        w.flush();
        final IndexReader r = DirectoryReader.open(w);
        w.close();

        IndexSearcher s = newSearcher(r);
        XYRectangle rectangle = new XYRectangle(-10, 10, -10, 10);
        for (ShapeField.QueryRelation relation : ShapeField.QueryRelation.values()) {
            Query indexQuery = XYShape.newGeometryQuery(FIELD_NAME, relation, rectangle);
            Query docValQuery = new CartesianShapeDocValuesQuery(FIELD_NAME, format, relation, rectangle);
            assertQueries(s, indexQuery, docValQuery, 1);
        }
        IOUtils.close(r, dir);
    }

    public void testIndexSimpleShapes() throws Exception {
        GeometryDocValueFormat format = randomFrom(GeometryDocValueFormat.values());
        IndexWriterConfig iwc = newIndexWriterConfig();
        // Else seeds may not reproduce:
        iwc.setMergeScheduler(new SerialMergeScheduler());
        // Else we can get O(N^2) merging:
        iwc.setMaxBufferedDocs(10);
        Directory dir = newDirectory();
        // RandomIndexWriter is too slow here:
        IndexWriter w = new IndexWriter(dir, iwc);
        final int numDocs = randomIntBetween(10, 1000);
        CartesianShapeIndexer indexer = new CartesianShapeIndexer(FIELD_NAME);
        for (int id = 0; id < numDocs; id++) {
            Document doc = new Document();
            @SuppressWarnings("unchecked")
            Function<Boolean, Geometry> geometryFunc = ESTestCase.randomFrom(
                ShapeTestUtils::randomLine,
                ShapeTestUtils::randomPoint,
                ShapeTestUtils::randomPolygon
            );
            Geometry geometry = geometryFunc.apply(false);
            List<IndexableField> fields = indexer.indexShape(geometry);
            for (IndexableField field : fields) {
                doc.add(field);
            }
            BinaryShapeDocValuesField docVal = new BinaryShapeDocValuesField(FIELD_NAME, CoordinateEncoder.CARTESIAN, format);
            docVal.add(fields, geometry);
            doc.add(docVal);
            w.addDocument(doc);
        }

        if (random().nextBoolean()) {
            w.forceMerge(1);
        }
        final IndexReader r = DirectoryReader.open(w);
        w.close();

        IndexSearcher s = newSearcher(r);
        for (int i = 0; i < 25; i++) {
            Geometry geometry = ShapeTestUtils.randomGeometry(false);
            for (ShapeRelation relation : ShapeRelation.values()) {
                Query indexQuery = XYQueriesUtils.toXYShapeQuery(geometry, FIELD_NAME, relation, IndexType.points(true, false), format);
                Query docValQuery = XYQueriesUtils.toXYShapeQuery(geometry, FIELD_NAME, relation, IndexType.docValuesOnly(), format);
                assertQueries(s, indexQuery, docValQuery, numDocs);
            }
        }
        IOUtils.close(r, dir);
    }

    public void testIndexMultiShapes() throws Exception {
        GeometryDocValueFormat format = randomFrom(GeometryDocValueFormat.values());
        IndexWriterConfig iwc = newIndexWriterConfig();
        // Else seeds may not reproduce:
        iwc.setMergeScheduler(new SerialMergeScheduler());
        // Else we can get O(N^2) merging:
        iwc.setMaxBufferedDocs(10);
        Directory dir = newDirectory();
        // RandomIndexWriter is too slow here:
        IndexWriter w = new IndexWriter(dir, iwc);
        final int numDocs = randomIntBetween(10, 100);
        CartesianShapeIndexer indexer = new CartesianShapeIndexer(FIELD_NAME);
        for (int id = 0; id < numDocs; id++) {
            Document doc = new Document();
            Geometry geometry = ShapeTestUtils.randomGeometryWithoutCircle(randomIntBetween(1, 5), false);
            List<IndexableField> fields = indexer.indexShape(geometry);
            for (IndexableField field : fields) {
                doc.add(field);
            }
            BinaryShapeDocValuesField docVal = new BinaryShapeDocValuesField(FIELD_NAME, CoordinateEncoder.CARTESIAN, format);
            docVal.add(fields, geometry);
            doc.add(docVal);
            w.addDocument(doc);
        }

        if (random().nextBoolean()) {
            w.forceMerge(1);
        }
        final IndexReader r = DirectoryReader.open(w);
        w.close();

        IndexSearcher s = newSearcher(r);
        for (int i = 0; i < 25; i++) {
            Geometry geometry = ShapeTestUtils.randomGeometry(false);
            for (ShapeRelation relation : ShapeRelation.values()) {
                Query indexQuery = XYQueriesUtils.toXYShapeQuery(geometry, FIELD_NAME, relation, IndexType.points(true, false), format);
                Query docValQuery = XYQueriesUtils.toXYShapeQuery(geometry, FIELD_NAME, relation, IndexType.docValuesOnly(), format);
                assertQueries(s, indexQuery, docValQuery, numDocs);
            }
        }
        IOUtils.close(r, dir);
    }

    private void assertQueries(IndexSearcher s, Query indexQuery, Query docValQuery, int numDocs) throws IOException {
        assertEquals(s.count(indexQuery), s.count(docValQuery));
        CheckHits.checkEqual(docValQuery, s.search(indexQuery, numDocs).scoreDocs, s.search(docValQuery, numDocs).scoreDocs);
    }
}
