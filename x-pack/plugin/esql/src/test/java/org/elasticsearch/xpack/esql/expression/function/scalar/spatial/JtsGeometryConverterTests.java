/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.spatial;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.geo.GeometryTestUtils;
import org.elasticsearch.geometry.Circle;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.GeometryCollection;
import org.elasticsearch.geometry.Line;
import org.elasticsearch.geometry.LinearRing;
import org.elasticsearch.geometry.MultiLine;
import org.elasticsearch.geometry.MultiPoint;
import org.elasticsearch.geometry.MultiPolygon;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.geometry.Polygon;
import org.elasticsearch.geometry.Rectangle;
import org.elasticsearch.geometry.utils.WellKnownBinary;
import org.elasticsearch.test.ESTestCase;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.io.WKTReader;

import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.UNSPECIFIED;
import static org.hamcrest.Matchers.containsString;

public class JtsGeometryConverterTests extends ESTestCase {
    private final JtsGeometryConverter converter = new JtsGeometryConverter(new GeometryFactory());

    /** Converting directly must give exactly the JTS geometry that reading the WKB of the same geometry gives. */
    public void testMatchesWkbConversion() throws Exception {
        for (int i = 0; i < 100; i++) {
            Geometry geometry = randomGeometry(randomIntBetween(0, 2));
            org.locationtech.jts.geom.Geometry viaWkb = UNSPECIFIED.wkbToJtsGeometry(
                new BytesRef(WellKnownBinary.toWKB(geometry, ByteOrder.LITTLE_ENDIAN))
            );
            org.locationtech.jts.geom.Geometry direct = converter.toJts(geometry);
            assertEquals(viaWkb.getGeometryType(), direct.getGeometryType());
            assertTrue("expected " + viaWkb + " but was " + direct, direct.equalsExact(viaWkb));
        }
    }

    public void testRectangleIsPolygon() {
        Rectangle rectangle = randomValueOtherThanMany(r -> r.getMinX() > r.getMaxX(), GeometryTestUtils::randomRectangle);
        org.locationtech.jts.geom.Geometry direct = converter.toJts(rectangle);
        org.locationtech.jts.geom.Geometry expected = new GeometryFactory().toGeometry(
            new Envelope(rectangle.getMinX(), rectangle.getMaxX(), rectangle.getMinY(), rectangle.getMaxY())
        );
        assertEquals("Polygon", direct.getGeometryType());
        assertTrue("expected " + expected + " but was " + direct, direct.norm().equalsExact(expected.norm()));
    }

    /** A geo rectangle with {@code minX > maxX} crosses the dateline, so it is split there into two polygons. */
    public void testRectangleCrossingDatelineIsSplit() throws Exception {
        assertConverts(
            "MULTIPOLYGON (((170 -10, 180 -10, 180 10, 170 10, 170 -10)), ((-180 -10, -170 -10, -170 10, -180 10, -180 -10)))",
            new Rectangle(170, -170, 10, -10)
        );
    }

    public void testPolygonWithHoles() throws Exception {
        Polygon polygon = new Polygon(
            ring(0, 0, 10, 0, 10, 10, 0, 10, 0, 0),
            List.of(ring(1, 1, 2, 1, 2, 2, 1, 2, 1, 1), ring(5, 5, 6, 5, 6, 6, 5, 6, 5, 5))
        );
        assertConverts("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (1 1, 2 1, 2 2, 1 2, 1 1), (5 5, 6 5, 6 6, 5 6, 5 5))", polygon);
        assertConverts(
            "MULTIPOLYGON (((0 0, 10 0, 10 10, 0 10, 0 0), (1 1, 2 1, 2 2, 1 2, 1 1), (5 5, 6 5, 6 6, 5 6, 5 5)))",
            new MultiPolygon(List.of(polygon))
        );
    }

    public void testEmptyGeometries() throws Exception {
        assertConverts("POINT EMPTY", Point.EMPTY);
        assertConverts("LINESTRING EMPTY", Line.EMPTY);
        assertConverts("POLYGON EMPTY", Polygon.EMPTY);
        assertConverts("POLYGON EMPTY", Rectangle.EMPTY);
        assertConverts("MULTIPOINT EMPTY", MultiPoint.EMPTY);
        assertConverts("MULTILINESTRING EMPTY", MultiLine.EMPTY);
        assertConverts("MULTIPOLYGON EMPTY", MultiPolygon.EMPTY);
        assertConverts("GEOMETRYCOLLECTION EMPTY", GeometryCollection.EMPTY);
        assertConverts("GEOMETRYCOLLECTION (POINT EMPTY, POLYGON EMPTY)", new GeometryCollection<>(List.of(Point.EMPTY, Polygon.EMPTY)));
    }

    public void testNestedCollections() throws Exception {
        Geometry nested = new GeometryCollection<>(
            List.of(
                new GeometryCollection<>(List.of(new Point(1, 2), new GeometryCollection<>(List.of(new Rectangle(0, 1, 1, 0))))),
                new Line(new double[] { 0, 1 }, new double[] { 0, 1 })
            )
        );
        assertConverts(
            "GEOMETRYCOLLECTION (GEOMETRYCOLLECTION (POINT (1 2), GEOMETRYCOLLECTION (POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0)))),"
                + " LINESTRING (0 0, 1 1))",
            nested
        );
    }

    /**
     * Elasticsearch polygons need closed rings of at least four points, but a bare linear ring only needs two, fewer
     * than JTS accepts. The fused transforms turn the {@link IllegalArgumentException} into a warning and a null, as
     * the evaluators do.
     */
    public void testInvalidRingIsRejected() {
        LinearRing ring = ring(0, 0, 0, 0);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> converter.toJts(ring));
        assertThat(e.getMessage(), containsString("Invalid number of points in LinearRing"));
    }

    public void testCircleIsRejected() {
        Circle circle = GeometryTestUtils.randomCircle(false);
        expectThrows(IllegalArgumentException.class, () -> converter.toJts(circle));
    }

    private void assertConverts(String expectedWkt, Geometry geometry) throws Exception {
        org.locationtech.jts.geom.Geometry expected = new WKTReader().read(expectedWkt);
        org.locationtech.jts.geom.Geometry direct = converter.toJts(geometry);
        assertEquals(expected.getGeometryType(), direct.getGeometryType());
        assertTrue("expected " + expected + " but was " + direct, direct.equalsExact(expected));
    }

    private static LinearRing ring(double... coordinates) {
        double[] x = new double[coordinates.length / 2];
        double[] y = new double[coordinates.length / 2];
        for (int i = 0; i < x.length; i++) {
            x[i] = coordinates[2 * i];
            y[i] = coordinates[2 * i + 1];
        }
        return new LinearRing(x, y);
    }

    private static Geometry randomGeometry(int depth) {
        return switch (randomIntBetween(0, depth > 0 ? 6 : 5)) {
            case 0 -> GeometryTestUtils.randomPoint(false);
            case 1 -> GeometryTestUtils.randomMultiPoint(false);
            case 2 -> GeometryTestUtils.randomLine(false);
            case 3 -> GeometryTestUtils.randomMultiLine(false);
            case 4 -> GeometryTestUtils.randomPolygon(false);
            case 5 -> GeometryTestUtils.randomMultiPolygon(false);
            case 6 -> {
                List<Geometry> geometries = new ArrayList<>();
                for (int i = randomIntBetween(1, 4); i > 0; i--) {
                    geometries.add(randomGeometry(depth - 1));
                }
                yield new GeometryCollection<>(geometries);
            }
            default -> throw new AssertionError("unexpected geometry kind");
        };
    }
}
