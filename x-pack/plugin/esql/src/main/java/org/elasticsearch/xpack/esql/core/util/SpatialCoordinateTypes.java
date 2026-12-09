/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.util;

import org.apache.lucene.geo.GeoEncodingUtils;
import org.apache.lucene.geo.XYEncodingUtils;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.geometry.Rectangle;
import org.elasticsearch.geometry.utils.CartesianValidator;
import org.elasticsearch.geometry.utils.GeographyValidator;
import org.elasticsearch.geometry.utils.GeometryValidator;
import org.elasticsearch.geometry.utils.WellKnownBinary;
import org.elasticsearch.geometry.utils.WellKnownText;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.impl.CoordinateArraySequence;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;
import org.locationtech.jts.io.WKTWriter;

import java.nio.ByteOrder;

import static org.apache.lucene.geo.GeoEncodingUtils.encodeLatitude;
import static org.apache.lucene.geo.GeoEncodingUtils.encodeLongitude;

public enum SpatialCoordinateTypes {
    GEO {
        @Override
        public double decodeX(long encoded) {
            return GeoEncodingUtils.decodeLongitude((int) encoded);
        }

        @Override
        public double decodeY(long encoded) {
            return GeoEncodingUtils.decodeLatitude((int) (encoded >>> 32));
        }

        @Override
        public long pointAsLong(double x, double y) {
            int latitudeEncoded = encodeLatitude(y);
            int longitudeEncoded = encodeLongitude(x);
            return (((long) latitudeEncoded) << 32) | (longitudeEncoded & 0xFFFFFFFFL);
        }

        @Override
        public GeometryValidator validator() {
            // We validate the lat/lon values, and ignore any z values
            return GeographyValidator.instance(true);
        }
    },
    CARTESIAN {

        private static final int MAX_VAL_ENCODED = XYEncodingUtils.encode((float) XYEncodingUtils.MAX_VAL_INCL);
        private static final int MIN_VAL_ENCODED = XYEncodingUtils.encode((float) XYEncodingUtils.MIN_VAL_INCL);

        @Override
        public double decodeX(long encoded) {
            final int x = checkCoordinate((int) (encoded >>> 32));
            return XYEncodingUtils.decode(x);
        }

        @Override
        public double decodeY(long encoded) {
            final int y = checkCoordinate((int) (encoded & 0xFFFFFFFF));
            return XYEncodingUtils.decode(y);
        }

        private int checkCoordinate(int i) {
            if (i > MAX_VAL_ENCODED || i < MIN_VAL_ENCODED) {
                throw new IllegalArgumentException("Failed to convert invalid encoded value to cartesian point");
            }
            return i;
        }

        @Override
        public long pointAsLong(double x, double y) {
            final long xi = XYEncodingUtils.encode((float) x);
            final long yi = XYEncodingUtils.encode((float) y);
            return (yi & 0xFFFFFFFFL) | xi << 32;
        }

        @Override
        public GeometryValidator validator() {
            return CartesianValidator.INSTANCE;
        }
    },
    UNSPECIFIED {
        @Override
        public double decodeX(long encoded) {
            throw new UnsupportedOperationException("Cannot convert long to point without specifying coordinate type");
        }

        @Override
        public double decodeY(long encoded) {
            throw new UnsupportedOperationException("Cannot convert long to point without specifying coordinate type");
        }

        @Override
        public long pointAsLong(double x, double y) {
            throw new UnsupportedOperationException("Cannot convert point to long without specifying coordinate type");
        }
    };

    protected GeometryValidator validator() {
        return GeometryValidator.NOOP;
    }

    public abstract double decodeX(long encoded);

    public abstract double decodeY(long encoded);

    public Point longAsPoint(long encoded) {
        return new Point(decodeX(encoded), decodeY(encoded));
    }

    public abstract long pointAsLong(double x, double y);

    public long wkbAsLong(BytesRef wkb) {
        Point point = wkbAsPoint(wkb);
        return pointAsLong(point.getX(), point.getY());
    }

    public Point wkbAsPoint(BytesRef wkb) {
        Geometry geometry = WellKnownBinary.fromWKB(validator(), false, wkb.bytes, wkb.offset, wkb.length);
        if (geometry instanceof Point point) {
            return point;
        } else {
            throw new IllegalArgumentException("Unsupported geometry: " + geometry.type());
        }
    }

    public BytesRef longAsWkb(long encoded) {
        return asWkb(longAsPoint(encoded));
    }

    public String asWkt(Geometry geometry) {
        return WellKnownText.toWKT(geometry);
    }

    public BytesRef asWkb(Geometry geometry) {
        return new BytesRef(WellKnownBinary.toWKB(geometry, ByteOrder.LITTLE_ENDIAN));
    }

    public BytesRef wktToWkb(String wkt) {
        try {
            return new BytesRef(WellKnownBinary.fromWKT(wkt, ByteOrder.LITTLE_ENDIAN, false, validator()));
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to parse WKT: " + e.getMessage(), e);
        }
    }

    public String wkbToWkt(BytesRef wkb) {
        return WellKnownText.fromWKB(wkb.bytes, wkb.offset, wkb.length);
    }

    public Geometry wkbToGeometry(BytesRef wkb) {
        return WellKnownBinary.fromWKB(validator(), false, wkb.bytes, wkb.offset, wkb.length);
    }

    public org.locationtech.jts.geom.Geometry wkbToJtsGeometry(BytesRef wkb) throws ParseException, IllegalArgumentException {
        String wkt = wkbToWkt(wkb);
        if (wkt.startsWith("BBOX")) {
            Geometry geometry = WellKnownBinary.fromWKB(GeometryValidator.NOOP, true, wkb.bytes, wkb.offset, wkb.length);
            if (geometry instanceof Rectangle rect) {
                var geomFactory = new GeometryFactory();
                if (rect.getMinX() > rect.getMaxX()) {
                    // Only geo rectangles can have minX > maxX, which means they cross the dateline, so split them there as
                    // the geo indexer does, instead of covering the rest of the world between maxX and minX. There is no CRS
                    // here, so this relies on cartesian BBOX with minX > maxX being rejected at parse time.
                    // A half with zero width would make the MULTIPOLYGON invalid, so drop it.
                    if (rect.getMinX() == 180) {
                        return box(geomFactory, -180, rect.getMaxX(), rect.getMinY(), rect.getMaxY());
                    }
                    if (rect.getMaxX() == -180) {
                        return box(geomFactory, rect.getMinX(), 180, rect.getMinY(), rect.getMaxY());
                    }
                    return geomFactory.createMultiPolygon(
                        new Polygon[] {
                            box(geomFactory, rect.getMinX(), 180, rect.getMinY(), rect.getMaxY()),
                            box(geomFactory, -180, rect.getMaxX(), rect.getMinY(), rect.getMaxY()) }
                    );
                }
                return box(geomFactory, rect.getMinX(), rect.getMaxX(), rect.getMinY(), rect.getMaxY());
            }
        }
        WKTReader reader = new WKTReader();
        return reader.read(wkt);
    }

    private static Polygon box(GeometryFactory geomFactory, double minX, double maxX, double minY, double maxY) {
        var bottomLeft = new Coordinate(minX, minY);
        var bottomRight = new Coordinate(maxX, minY);
        var topRight = new Coordinate(maxX, maxY);
        var topLeft = new Coordinate(minX, maxY);

        var coordinates = new Coordinate[] { bottomLeft, bottomRight, topRight, topLeft, bottomLeft };
        var linearRing = new LinearRing(new CoordinateArraySequence(coordinates), geomFactory);
        return new Polygon(linearRing, null, geomFactory);
    }

    public BytesRef jtsGeometryToWkb(org.locationtech.jts.geom.Geometry jtsGeometry) {
        if (jtsGeometry instanceof org.locationtech.jts.geom.Point && jtsGeometry.isEmpty()) {
            // Empty Point cannot be represented in WKB in the ES geometry library; use an empty
            // GeometryCollection as the canonical representation of an empty result.
            return wktToWkb("GEOMETRYCOLLECTION EMPTY");
        }
        WKTWriter writer = new WKTWriter();
        String wkt = writer.write(jtsGeometry);
        // JTS writes MULTIPOINT with inner parens per point: MULTIPOINT ((x1 y1), (x2 y2))
        // The ES WKT parser expects the flat OGC form: MULTIPOINT (x1 y1, x2 y2)
        if (wkt.startsWith("MULTIPOINT ((")) {
            wkt = normalizeMultiPointWkt(wkt);
        }
        return wktToWkb(wkt);
    }

    private static String normalizeMultiPointWkt(String jtsMultiPointWkt) {
        // Convert MULTIPOINT ((x1 y1), (x2 y2), ...) to MULTIPOINT (x1 y1, x2 y2, ...)
        int start = jtsMultiPointWkt.indexOf("((");
        int end = jtsMultiPointWkt.lastIndexOf("))");
        if (start < 0 || end < 0) {
            return jtsMultiPointWkt;
        }
        String inner = jtsMultiPointWkt.substring(start + 1, end + 1);
        // inner is now: (x1 y1), (x2 y2), ... — strip all inner parentheses
        String flat = inner.replace("(", "").replace(")", "");
        return jtsMultiPointWkt.substring(0, start) + "(" + flat + ")";
    }

}
