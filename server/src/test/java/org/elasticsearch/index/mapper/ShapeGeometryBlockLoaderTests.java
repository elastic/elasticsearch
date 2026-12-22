/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.geo.Orientation;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.Line;
import org.elasticsearch.geometry.LinearRing;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.geometry.Polygon;
import org.elasticsearch.geometry.utils.WellKnownBinary;
import org.elasticsearch.index.mapper.AbstractShapeGeometryFieldMapper.AbstractShapeGeometryFieldType.BoundsAndCentroidBlockLoader;
import org.elasticsearch.index.mapper.AbstractShapeGeometryFieldMapper.AbstractShapeGeometryFieldType.BoundsBlockLoader;
import org.elasticsearch.index.mapper.AbstractShapeGeometryFieldMapper.AbstractShapeGeometryFieldType.CentroidBlockLoader;
import org.elasticsearch.index.mapper.AbstractShapeGeometryFieldMapper.AbstractShapeGeometryFieldType.GeometryBlockLoader;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.MockWarnings;
import org.elasticsearch.index.mapper.blockloader.docvalues.BlockDocValuesReader;
import org.elasticsearch.lucene.spatial.CentroidCalculator;
import org.elasticsearch.lucene.spatial.CoordinateEncoder;
import org.elasticsearch.lucene.spatial.GeometryDocValueFormat;
import org.elasticsearch.lucene.spatial.GeometryDocValueReader;
import org.elasticsearch.lucene.spatial.GeometryDocValueWriter;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Checks that {@link GeometryBlockLoader} loads the geometries reconstructed from every document's doc values as WKB,
 * one value per indexed value, or, when configured with a {@link BlockLoaderFunctionConfig.GeometryTransform}, hands all
 * values of the document to the transformer as one geometry instead. The real transformers are supplied by ES|QL and
 * tested there; here a stand-in returns null for points and the WKB of anything else, so the expected values can be
 * recomputed independently from the doc values.
 */
public class ShapeGeometryBlockLoaderTests extends ESTestCase {
    private static final String FIELD = "field";
    private static final String VALUE_COUNT_FIELD = "value_count";
    private static final GeoShapeIndexer INDEXER = new GeoShapeIndexer(Orientation.CCW, FIELD);

    public void testLoadsWkb() throws Exception {
        assertLoads(new GeometryBlockLoader(FIELD, CoordinateEncoder.GEO), "GeometryFromShapeDocValues[field]", false);
    }

    public void testLoadsTransformed() throws Exception {
        MockWarnings warnings = new MockWarnings();
        var transform = new BlockLoaderFunctionConfig.GeometryTransform(BlockLoaderFunctionConfig.Function.ST_SIMPLIFY, 1.5, w -> {
            assertThat("the loader must pass its warnings to the transformer", w, sameInstance(warnings));
            return geometry -> geometry instanceof Point ? null : toWkb(geometry);
        });
        assertLoads(
            new GeometryBlockLoader(FIELD, CoordinateEncoder.GEO, transform, warnings),
            "GeometryTransformFromShapeDocValues[field, ST_SIMPLIFY]",
            true
        );
    }

    public void testReleasesBreakerWhenOpeningFails() throws Exception {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(5));
        try (Directory dir = newDirectory(); RandomIndexWriter iw = new RandomIndexWriter(random(), dir)) {
            iw.addDocument(List.of());
            try (DirectoryReader dr = iw.getReader()) {
                LeafReader failing = new FilterLeafReader(getOnlyLeafReader(dr)) {
                    @Override
                    public BinaryDocValues getBinaryDocValues(String field) throws IOException {
                        throw new IOException("simulated failure");
                    }

                    @Override
                    public CacheHelper getCoreCacheHelper() {
                        return null;
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return null;
                    }
                };
                List<BlockDocValuesReader.DocValuesBlockLoader> loaders = List.of(
                    new GeometryBlockLoader(FIELD, CoordinateEncoder.GEO),
                    new BoundsBlockLoader(FIELD, GeometryDocValueFormat.V2),
                    new CentroidBlockLoader(FIELD, CoordinateEncoder.GEO, GeometryDocValueFormat.V2),
                    new BoundsAndCentroidBlockLoader(FIELD, CoordinateEncoder.GEO, GeometryDocValueFormat.V2)
                );
                for (BlockDocValuesReader.DocValuesBlockLoader loader : loaders) {
                    expectThrows(IOException.class, () -> loader.reader(breaker, failing.getContext()));
                    assertThat(loader.toString(), breaker.getUsed(), equalTo(0L));
                }
            }
        }
    }

    public void testTransformEqualityIgnoresTransformers() {
        var transform = new BlockLoaderFunctionConfig.GeometryTransform(
            BlockLoaderFunctionConfig.Function.ST_SIMPLIFY,
            1.5,
            w -> g -> null
        );
        var same = new BlockLoaderFunctionConfig.GeometryTransform(BlockLoaderFunctionConfig.Function.ST_SIMPLIFY, 1.5, w -> g -> null);
        var other = new BlockLoaderFunctionConfig.GeometryTransform(BlockLoaderFunctionConfig.Function.ST_SIMPLIFY, 2, w -> g -> null);
        assertEquals(transform, same);
        assertEquals(transform.hashCode(), same.hashCode());
        assertNotEquals(transform, other);
        var buffer = new BlockLoaderFunctionConfig.GeometryTransform(
            BlockLoaderFunctionConfig.Function.ST_BUFFER,
            1.5,
            "a",
            w -> g -> null
        );
        var otherOptions = new BlockLoaderFunctionConfig.GeometryTransform(
            BlockLoaderFunctionConfig.Function.ST_BUFFER,
            1.5,
            "b",
            w -> g -> null
        );
        assertNotEquals(transform, buffer);
        assertNotEquals(buffer, otherOptions);
        assertNotEquals(buffer.hashCode(), otherOptions.hashCode());
        expectThrows(
            IllegalArgumentException.class,
            () -> new BlockLoaderFunctionConfig.GeometryTransform(BlockLoaderFunctionConfig.Function.ST_GEOHASH, 1, w -> g -> null)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new BlockLoaderFunctionConfig.GeometryTransform(BlockLoaderFunctionConfig.Function.ST_BUFFER, 1, null, w -> g -> null)
        );
    }

    /**
     * @param transformed whether the loader hands each document to the stand-in transformer, which nulls points
     */
    private void assertLoads(GeometryBlockLoader loader, String loaderDescription, boolean transformed) throws Exception {
        assertThat(loader, hasToString(loaderDescription));
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(5));
        try (Directory dir = newDirectory(); RandomIndexWriter iw = new RandomIndexWriter(random(), dir)) {
            int docCount = between(50, 300);
            for (int i = 0; i < docCount; i++) {
                List<IndexableField> doc = new ArrayList<>(2);
                int valueCount = randomFrom(0, 1, 1, 1, 2, 3);
                if (valueCount > 0) {
                    CentroidCalculator centroid = new CentroidCalculator();
                    List<IndexableField> indexableFields = new ArrayList<>();
                    List<Geometry> normalized = new ArrayList<>(valueCount);
                    for (int v = 0; v < valueCount; v++) {
                        Geometry geometry = randomGeometry();
                        centroid.add(geometry);
                        Geometry normalizedValue = INDEXER.normalize(geometry);
                        indexableFields.addAll(INDEXER.getIndexableFields(normalizedValue));
                        normalized.add(normalizedValue);
                    }
                    doc.add(
                        new BinaryDocValuesField(
                            FIELD,
                            GeometryDocValueWriter.write(indexableFields, CoordinateEncoder.GEO, centroid, normalized)
                        )
                    );
                }
                doc.add(new NumericDocValuesField(VALUE_COUNT_FIELD, valueCount));
                iw.addDocument(doc);
            }
            iw.forceMerge(1);
            try (DirectoryReader dr = iw.getReader()) {
                LeafReaderContext ctx = getOnlyLeafReader(dr).getContext();
                List<Object> expected = expected(ctx, transformed);
                try (BlockLoader.ColumnAtATimeReader reader = loader.reader(breaker, ctx)) {
                    assertThat(reader, hasToString("GeometryFromShapeDocValues"));
                    assertTrue("a fresh reader can start anywhere", reader.canReuse(0));
                    try (TestBlock block = (TestBlock) reader.read(TestBlock.factory(), TestBlock.docs(ctx), 0, false)) {
                        assertThat(block.size(), equalTo(ctx.reader().numDocs()));
                        for (int i = 0; i < block.size(); i++) {
                            assertThat("doc " + i, block.get(i), equalTo(expected.get(i)));
                        }
                    }
                    int lastDoc = ctx.reader().numDocs() - 1;
                    assertTrue("the reader can continue from where it is", reader.canReuse(lastDoc));
                    assertFalse("doc values cannot move backwards", reader.canReuse(lastDoc - 1));
                    boolean[] reusableFromOtherThread = new boolean[] { true };
                    Thread other = new Thread(() -> reusableFromOtherThread[0] = reader.canReuse(lastDoc));
                    other.start();
                    other.join();
                    assertFalse("only the creating thread can reuse the reader", reusableFromOtherThread[0]);
                }
                assertThat("nothing left on the breaker after close", breaker.getUsed(), equalTo(0L));
            }
        }
    }

    private static Geometry randomGeometry() {
        double x = randomDoubleBetween(-170, 160, true);
        double y = randomDoubleBetween(-80, 70, true);
        return switch (between(1, 3)) {
            case 1 -> new Point(x, y);
            case 2 -> new Line(new double[] { x, x + 3, x + 5 }, new double[] { y, y + 4, y + 1 });
            default -> new Polygon(new LinearRing(new double[] { x, x + 5, x + 5, x, x }, new double[] { y, y, y + 5, y + 5, y }));
        };
    }

    /**
     * Recomputes the expected value of every document straight from the doc values, in index order. Untransformed, each
     * indexed value is its own value, except that values made only of points are stored, and so loaded, as one.
     * Transformed, all values are handed to the transformer as one geometry, and the stand-in transformer nulls points.
     */
    private static List<Object> expected(LeafReaderContext ctx, boolean transformed) throws IOException {
        var docValues = ctx.reader().getBinaryDocValues(FIELD);
        var valueCounts = ctx.reader().getNumericDocValues(VALUE_COUNT_FIELD);
        GeometryDocValueReader reader = new GeometryDocValueReader(GeometryDocValueFormat.V2);
        List<Object> expected = new ArrayList<>();
        for (int doc = 0; doc < ctx.reader().numDocs(); doc++) {
            if (docValues == null || docValues.advanceExact(doc) == false) {
                expected.add(null);
                continue;
            }
            reader.reset(docValues.binaryValue());
            if (transformed) {
                Geometry geometry = reader.getGeometry(CoordinateEncoder.GEO);
                expected.add(geometry instanceof Point ? null : toWkb(geometry));
                continue;
            }
            List<Geometry> geometries = reader.getGeometries(CoordinateEncoder.GEO);
            assertTrue(valueCounts.advanceExact(doc));
            if (reader.isPointsOnly()) {
                assertThat(geometries.size(), equalTo(1));
            } else {
                assertThat("one geometry per indexed value", (long) geometries.size(), equalTo(valueCounts.longValue()));
            }
            List<BytesRef> values = geometries.stream().map(ShapeGeometryBlockLoaderTests::toWkb).toList();
            expected.add(values.size() == 1 ? values.get(0) : values);
        }
        return expected;
    }

    private static BytesRef toWkb(Geometry geometry) {
        return new BytesRef(WellKnownBinary.toWKB(geometry, ByteOrder.LITTLE_ENDIAN));
    }
}
