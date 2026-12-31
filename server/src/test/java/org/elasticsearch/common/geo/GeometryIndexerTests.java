/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.geo;

import org.apache.lucene.index.IndexableField;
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
import org.elasticsearch.index.mapper.GeoShapeIndexer;
import org.elasticsearch.lucene.spatial.CartesianShapeIndexer;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.text.ParseException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class GeometryIndexerTests extends ESTestCase {

    GeoShapeIndexer indexer = new GeoShapeIndexer(Orientation.CCW, "test");

    public void testRectangle() {
        Rectangle indexed = new Rectangle(-179, -178, 10, -10);
        Geometry processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // a rectangle is broken into two triangles
        List<IndexableField> fields = indexer.indexShape(indexed);
        assertEquals(fields.size(), 2);

        indexed = new Rectangle(179, -179, 10, -10);
        processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // a rectangle crossing the dateline is broken into 4 triangles
        fields = indexer.indexShape(indexed);
        assertEquals(fields.size(), 4);
    }

    public void testDegeneratedRectangles() {
        Rectangle indexed = new Rectangle(-179, -179, 10, -10);
        Geometry processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // Rectangle is a line
        List<IndexableField> fields = indexer.indexShape(indexed);
        assertEquals(fields.size(), 1);

        indexed = new Rectangle(-179, -178, 10, 10);
        processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // Rectangle is a line
        fields = indexer.indexShape(indexed);
        assertEquals(fields.size(), 1);

        indexed = new Rectangle(-179, -179, 10, 10);
        processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // Rectangle is a point
        fields = indexer.indexShape(indexed);
        assertEquals(fields.size(), 1);

        indexed = new Rectangle(180, -179, 10, -10);
        processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // Rectangle crossing the dateline, one side is a line
        fields = indexer.indexShape(indexed);
        assertEquals(fields.size(), 3);

        indexed = new Rectangle(180, -179, 10, 10);
        processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // Rectangle crossing the dateline, one side is a point,
        // other side a line
        fields = indexer.indexShape(indexed);
        assertEquals(fields.size(), 2);

        indexed = new Rectangle(-178, -180, 10, -10);
        processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // Rectangle crossing the dateline, one side is a line
        fields = indexer.indexShape(indexed);
        assertEquals(fields.size(), 3);

        indexed = new Rectangle(-178, -180, 10, 10);
        processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // Rectangle crossing the dateline, one side is a point,
        // other side a line
        fields = indexer.indexShape(indexed);
        assertEquals(fields.size(), 2);

        indexed = new Rectangle(0.0, 1.0819389717881644E-299, 1.401298464324817E-45, 0.0);
        processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // Rectangle is a point
        fields = indexer.indexShape(processed);
        assertEquals(fields.size(), 1);

        indexed = new Rectangle(-1.4017117476654298E-170, 0.0, 0.0, -2.415012082648633E-174);
        processed = GeometryNormalizer.apply(Orientation.CCW, indexed);
        assertEquals(indexed, processed);

        // Rectangle is a triangle but needs to be computed quantize
        fields = indexer.indexShape(processed);
        assertEquals(fields.size(), 2);
    }

    public void testPolygon() {
        Polygon polygon = new Polygon(new LinearRing(new double[] { 160, 200, 200, 160, 160 }, new double[] { 10, 10, 20, 20, 10 }));
        Geometry indexed = new MultiPolygon(
            Arrays.asList(
                new Polygon(new LinearRing(new double[] { 180, 180, 160, 160, 180 }, new double[] { 10, 20, 20, 10, 10 })),
                new Polygon(new LinearRing(new double[] { -180, -180, -160, -160, -180 }, new double[] { 20, 10, 10, 20, 20 }))
            )
        );

        assertEquals(indexed, GeometryNormalizer.apply(Orientation.CCW, polygon));

        polygon = new Polygon(
            new LinearRing(new double[] { 160, 200, 200, 160, 160 }, new double[] { 10, 10, 20, 20, 10 }),
            Collections.singletonList(new LinearRing(new double[] { 165, 165, 195, 195, 165 }, new double[] { 12, 18, 18, 12, 12 }))
        );

        indexed = new MultiPolygon(
            Arrays.asList(
                new Polygon(
                    new LinearRing(
                        new double[] { 180, 180, 165, 165, 180, 180, 160, 160, 180 },
                        new double[] { 10, 12, 12, 18, 18, 20, 20, 10, 10 }
                    )
                ),
                new Polygon(
                    new LinearRing(
                        new double[] { -180, -180, -160, -160, -180, -180, -165, -165, -180 },
                        new double[] { 12, 10, 10, 20, 20, 18, 18, 12, 12 }
                    )
                )
            )
        );

        assertEquals(indexed, GeometryNormalizer.apply(Orientation.CCW, polygon));
    }

    public void testPolygonOrientation() throws IOException, ParseException {
        assertEquals(
            expected("POLYGON ((160 10, -160 10, -160 0, 160 0, 160 10))"), // current algorithm shifts edges to left
            actual("POLYGON ((160 0, 160 10, -160 10, -160 0, 160 0))", randomBoolean())
        ); // In WKT the orientation is ignored

        assertEquals(
            expected("POLYGON ((20 10, -20 10, -20 0, 20 0, 20 10)))"),
            actual("POLYGON ((20 0, 20 10, -20 10, -20 0, 20 0))", randomBoolean())
        );

        assertEquals(
            expected("POLYGON ((160 10, -160 10, -160 0, 160 0, 160 10))"),
            actual(polygon(null, 160, 0, 160, 10, -160, 10, -160, 0, 160, 0), true)
        );

        assertEquals(
            expected("MULTIPOLYGON (((180 0, 180 10, 160 10, 160 0, 180 0)), ((-180 10, -180 0, -160 0, -160 10, -180 10)))"),
            actual(polygon(randomBoolean() ? null : false, 160, 0, 160, 10, -160, 10, -160, 0, 160, 0), false)
        );

        assertEquals(
            expected("MULTIPOLYGON (((180 0, 180 10, 160 10, 160 0, 180 0)), ((-180 10, -180 0, -160 0, -160 10, -180 10)))"),
            actual(polygon(false, 160, 0, 160, 10, -160, 10, -160, 0, 160, 0), true)
        );

        assertEquals(
            expected("POLYGON ((20 10, -20 10, -20 0, 20 0, 20 10)))"),
            actual(polygon(randomBoolean() ? null : randomBoolean(), 20, 0, 20, 10, -20, 10, -20, 0, 20, 0), randomBoolean())
        );

        assertEquals(
            expected("POLYGON ((180 29, 180 38, 180 56, 180 53, 178 47, 177 23, 180 29))"),
            actual("POLYGON ((180 38,  180.0 56, 180.0 53, 178 47, 177 23, 180 29, 180 36, 180 37, 180 38))", randomBoolean())
        );

        assertEquals(
            expected("POLYGON ((-135 85, 135 85, 45 85, -45 85, -135 85))"),
            actual("POLYGON ((-45 85, -135 85, 135 85, 45 85, -45 85))", randomBoolean())
        );
    }

    public void testInvalidSelfCrossingPolygon() {
        Polygon polygon = new Polygon(
            new LinearRing(new double[] { 0, 0, 1, 0.5, 1.5, 1, 2, 2, 0 }, new double[] { 0, 2, 1.9, 1.8, 1.8, 1.9, 2, 0, 0 })
        );
        Exception e = expectThrows(IllegalArgumentException.class, () -> GeometryNormalizer.apply(Orientation.CCW, polygon));
        assertThat(e.getMessage(), containsString("Self-intersection at or near point ["));
        assertThat(e.getMessage(), not(containsString("NaN")));
    }

    public void testCrossingDateline() {
        Polygon polygon = new Polygon(new LinearRing(new double[] { 170, -170, -170, 170, 170 }, new double[] { -10, -10, 10, 10, -10 }));
        Geometry geometry = GeometryNormalizer.apply(Orientation.CCW, polygon);
        assertTrue(geometry instanceof MultiPolygon);
        polygon = new Polygon(new LinearRing(new double[] { 180, -170, -170, 170, 180 }, new double[] { -10, -5, 15, -15, -10 }));
        geometry = GeometryNormalizer.apply(Orientation.CCW, polygon);
        assertTrue(geometry instanceof MultiPolygon);
    }

    public void testPolygonAllCollinearPoints() {
        Polygon polygon = new Polygon(new LinearRing(new double[] { 0, 1, -1, 0 }, new double[] { 0, 1, -1, 0 }));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> indexer.indexShape(polygon));
        assertEquals("at least three non-collinear points required", e.getMessage());
    }

    /**
     * {@link Point#EMPTY} holds placeholder coordinates of (0, 0), which must not be indexed as a real point.
     */
    public void testEmptyPointIsNotIndexed() {
        assertEquals(Point.EMPTY, GeometryNormalizer.apply(Orientation.CCW, Point.EMPTY));
        assertEquals(0, indexer.indexShape(Point.EMPTY).size());

        Line line = new Line(new double[] { 10, 20 }, new double[] { 10, 20 });
        GeometryCollection<Geometry> collection = new GeometryCollection<>(List.of(Point.EMPTY, line));
        assertEquals(indexer.indexShape(line).size(), indexer.indexShape(collection).size());
    }

    /**
     * When another part of a collection needs normalizing, the empty point must still be dropped, not turned into (0, 0).
     */
    public void testEmptyPointInCollectionCrossingDatelineIsDropped() {
        Line line = new Line(new double[] { 170, 190 }, new double[] { 10, 20 });
        GeometryCollection<Geometry> collection = new GeometryCollection<>(List.of(Point.EMPTY, line));
        assertTrue(GeometryNormalizer.needsNormalize(Orientation.CCW, collection));
        Geometry normalized = GeometryNormalizer.apply(Orientation.CCW, collection);
        assertEquals(GeometryNormalizer.apply(Orientation.CCW, line), normalized);
        assertTrue(normalized instanceof MultiLine);
        assertEquals(indexer.indexShape(line).size(), indexer.indexShape(collection).size());
    }

    /**
     * A nested collection whose parts all normalize to empty geometries is dropped, so the rest still indexes.
     */
    public void testNestedEmptyCollectionCrossingDatelineIsDropped() {
        Line line = new Line(new double[] { 170, 190 }, new double[] { 10, 20 });
        GeometryCollection<Geometry> collection = new GeometryCollection<>(
            List.of(new GeometryCollection<>(List.of(Point.EMPTY)), new GeometryCollection<>(List.of(MultiPoint.EMPTY)), line)
        );
        assertEquals(GeometryNormalizer.apply(Orientation.CCW, line), GeometryNormalizer.apply(Orientation.CCW, collection));
        assertEquals(indexer.indexShape(line).size(), indexer.indexShape(collection).size());
        assertEquals(
            GeometryCollection.EMPTY,
            GeometryNormalizer.apply(Orientation.CCW, new GeometryCollection<>(List.of(new GeometryCollection<>(List.of(Point.EMPTY)))))
        );
    }

    /**
     * {@link GeoShapeIndexer#hasNothingToIndex} tells without tessellating whether indexing gives no fields.
     */
    public void testHasNothingToIndex() {
        Point point = new Point(10, 10);
        Line line = new Line(new double[] { 10, 20 }, new double[] { 10, 20 });
        for (Geometry geometry : List.<Geometry>of(
            Point.EMPTY,
            MultiPoint.EMPTY,
            GeometryCollection.EMPTY,
            new MultiPoint(List.of(Point.EMPTY)),
            new GeometryCollection<>(List.of(Point.EMPTY, MultiPoint.EMPTY)),
            new GeometryCollection<>(List.of(new GeometryCollection<>(List.of(Point.EMPTY)))),
            Line.EMPTY,
            Polygon.EMPTY,
            Rectangle.EMPTY,
            MultiLine.EMPTY,
            MultiPolygon.EMPTY,
            new GeometryCollection<>(List.of(Line.EMPTY, Polygon.EMPTY, Rectangle.EMPTY)),
            new GeometryCollection<>(List.of(Rectangle.EMPTY, point)),
            point,
            line,
            new MultiPoint(List.of(Point.EMPTY, point)),
            new GeometryCollection<>(List.of(Point.EMPTY, line)),
            new GeometryCollection<>(List.of(new GeometryCollection<>(List.of(Point.EMPTY)), point)),
            new Rectangle(10, 20, 20, 10),
            new Polygon(new LinearRing(new double[] { 0, 10, 10, 0 }, new double[] { 0, 0, 10, 0 }))
        )) {
            assertEquals(geometry.toString(), indexer.indexShape(geometry).isEmpty(), GeoShapeIndexer.hasNothingToIndex(geometry));
        }
    }

    private static final List<Geometry> EMPTY_GEOMETRIES = List.of(
        Point.EMPTY,
        Line.EMPTY,
        Polygon.EMPTY,
        Rectangle.EMPTY,
        MultiPoint.EMPTY,
        MultiLine.EMPTY,
        MultiPolygon.EMPTY,
        GeometryCollection.EMPTY
    );

    /**
     * An empty geometry of any type is a null value: it indexes nothing, alone or in a collection, whether or not the
     * collection needs normalizing. Empty points and rectangles hold placeholder coordinates of (0, 0), which must not be
     * indexed, and empty lines and polygons must not fail.
     */
    public void testEmptyGeometriesAreNotIndexed() {
        CartesianShapeIndexer cartesianIndexer = new CartesianShapeIndexer("test");
        Point point = new Point(10, 10);
        Line crossing = new Line(new double[] { 170, 190 }, new double[] { 10, 20 });
        for (Geometry empty : EMPTY_GEOMETRIES) {
            String message = empty.toString();
            assertEquals(message, 0, indexer.indexShape(empty).size());
            assertEquals(message, 0, cartesianIndexer.indexShape(empty).size());

            GeometryCollection<Geometry> withPoint = new GeometryCollection<>(List.of(empty, point));
            assertEquals(message, indexer.indexShape(point).size(), indexer.indexShape(withPoint).size());
            assertEquals(message, cartesianIndexer.indexShape(point).size(), cartesianIndexer.indexShape(withPoint).size());

            GeometryCollection<Geometry> withCrossing = new GeometryCollection<>(List.of(empty, crossing));
            assertEquals(message, indexer.indexShape(crossing).size(), indexer.indexShape(withCrossing).size());
        }
    }

    public void testCartesianEmptyPointIsNotIndexed() {
        CartesianShapeIndexer cartesianIndexer = new CartesianShapeIndexer("test");
        assertEquals(0, cartesianIndexer.indexShape(Point.EMPTY).size());

        Line line = new Line(new double[] { 10, 20 }, new double[] { 10, 20 });
        GeometryCollection<Geometry> collection = new GeometryCollection<>(List.of(Point.EMPTY, line));
        assertEquals(cartesianIndexer.indexShape(line).size(), cartesianIndexer.indexShape(collection).size());
    }

    private XContentBuilder polygon(Boolean orientation, double... val) throws IOException {
        XContentBuilder pointGeoJson = XContentFactory.jsonBuilder().startObject();
        {
            pointGeoJson.field("type", "polygon");
            if (orientation != null) {
                pointGeoJson.field("orientation", orientation ? "right" : "left");
            }
            pointGeoJson.startArray("coordinates").startArray();
            {
                assertEquals(0, val.length % 2);
                for (int i = 0; i < val.length; i += 2) {
                    pointGeoJson.startArray().value(val[i]).value(val[i + 1]).endArray();
                }
            }
            pointGeoJson.endArray().endArray();
        }
        pointGeoJson.endObject();
        return pointGeoJson;
    }

    private Geometry expected(String wkt) throws IOException, ParseException {
        return parseGeometry(wkt, true);
    }

    private Geometry actual(String wkt, boolean rightOrientation) throws IOException, ParseException {
        Geometry shape = parseGeometry(wkt, rightOrientation);
        return GeometryNormalizer.apply(Orientation.CCW, shape);
    }

    private Geometry actual(XContentBuilder geoJson, boolean rightOrientation) throws IOException, ParseException {
        Geometry shape = parseGeometry(geoJson, rightOrientation);
        return GeometryNormalizer.apply(Orientation.CCW, shape);
    }

    private Geometry parseGeometry(String wkt, boolean rightOrientation) throws IOException, ParseException {
        XContentBuilder json = XContentFactory.jsonBuilder().startObject().field("value", wkt).endObject();
        try (XContentParser parser = createParser(json)) {
            parser.nextToken();
            parser.nextToken();
            parser.nextToken();
            GeometryParser geometryParser = new GeometryParser(rightOrientation, true, true);
            return geometryParser.parse(parser);
        }
    }

    private Geometry parseGeometry(XContentBuilder geoJson, boolean rightOrientation) throws IOException, ParseException {
        try (XContentParser parser = createParser(geoJson)) {
            parser.nextToken();
            GeometryParser geometryParser = new GeometryParser(rightOrientation, true, true);
            return geometryParser.parse(parser);
        }
    }
}
