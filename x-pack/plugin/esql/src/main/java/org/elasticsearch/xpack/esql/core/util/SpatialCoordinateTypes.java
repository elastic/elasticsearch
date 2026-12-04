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
import org.elasticsearch.geometry.GeometryCollection;
import org.elasticsearch.geometry.LinearRing;
import org.elasticsearch.geometry.MultiPolygon;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.geometry.Polygon;
import org.elasticsearch.geometry.Rectangle;
import org.elasticsearch.geometry.ShapeType;
import org.elasticsearch.geometry.utils.CartesianValidator;
import org.elasticsearch.geometry.utils.GeographyValidator;
import org.elasticsearch.geometry.utils.GeometryValidator;
import org.elasticsearch.geometry.utils.WellKnownBinary;
import org.elasticsearch.geometry.utils.WellKnownText;
import org.locationtech.jts.io.ByteOrderValues;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKBReader;
import org.locationtech.jts.io.WKBWriter;
import org.locationtech.jts.io.WKTReader;

import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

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

    /**
     * Whether JTS can read this WKB directly: a two-dimensional OGC geometry type. Geometries with Z use the ISO type
     * codes, and circles and bounding boxes use Elasticsearch-specific types, so those take the slower WKT path.
     */
    private static boolean isTwoDimensionalOgcWkb(BytesRef wkb) {
        int type = wkbType(wkb);
        return type >= 1 && type <= GEOMETRY_COLLECTION_WKB_TYPE;
    }

    private static final int GEOMETRY_COLLECTION_WKB_TYPE = 7;

    /** The geometry type code at the start of the WKB, or -1 if the WKB is too short to hold one. */
    private static int wkbType(BytesRef wkb) {
        if (wkb.length < 5) {
            return -1;
        }
        byte[] bytes = wkb.bytes;
        int b = wkb.offset;
        return bytes[b] == 0
            ? ((bytes[b + 1] & 0xFF) << 24) | ((bytes[b + 2] & 0xFF) << 16) | ((bytes[b + 3] & 0xFF) << 8) | (bytes[b + 4] & 0xFF)
            : ((bytes[b + 4] & 0xFF) << 24) | ((bytes[b + 3] & 0xFF) << 16) | ((bytes[b + 2] & 0xFF) << 8) | (bytes[b + 1] & 0xFF);
    }

    public String wkbToWkt(BytesRef wkb) {
        return WellKnownText.fromWKB(wkb.bytes, wkb.offset, wkb.length);
    }

    public Geometry wkbToGeometry(BytesRef wkb) {
        return WellKnownBinary.fromWKB(validator(), false, wkb.bytes, wkb.offset, wkb.length);
    }

    public org.locationtech.jts.geom.Geometry wkbToJtsGeometry(BytesRef wkb) throws ParseException, IllegalArgumentException {
        if (isTwoDimensionalOgcWkb(wkb)) {
            // Reading the binary directly avoids formatting and re-parsing every coordinate as text
            byte[] bytes = wkb.offset == 0 && wkb.length == wkb.bytes.length
                ? wkb.bytes
                : Arrays.copyOfRange(wkb.bytes, wkb.offset, wkb.offset + wkb.length);
            try {
                return new WKBReader().read(bytes);
            } catch (ParseException e) {
                // A collection can hold Elasticsearch-specific types, such as bounding boxes, that JTS cannot read
                if (wkbType(wkb) != GEOMETRY_COLLECTION_WKB_TYPE) {
                    throw e;
                }
            }
        }
        String wkt = wkbToWkt(wkb);
        if (wkt.contains("BBOX")) {
            Geometry geometry = WellKnownBinary.fromWKB(GeometryValidator.NOOP, true, wkb.bytes, wkb.offset, wkb.length);
            wkt = WellKnownText.toWKT(rectanglesToPolygons(geometry));
        }
        WKTReader reader = new WKTReader();
        return reader.read(wkt);
    }

    /**
     * Replaces bounding boxes, at the top level or inside collections, with the equivalent polygons, which JTS can read.
     * This matches how shapes reconstructed from doc values reach the JTS-based functions.
     */
    private static Geometry rectanglesToPolygons(Geometry geometry) {
        if (geometry instanceof Rectangle rectangle) {
            if (rectangle.isEmpty()) {
                return Polygon.EMPTY;
            }
            double minY = rectangle.getMinY();
            double maxY = rectangle.getMaxY();
            if (rectangle.getMinX() > rectangle.getMaxX()) {
                // Only geo rectangles can have minX > maxX, which means they cross the dateline, so split them there as
                // the geo indexer does, instead of covering the rest of the world between maxX and minX
                return new MultiPolygon(List.of(box(rectangle.getMinX(), 180, minY, maxY), box(-180, rectangle.getMaxX(), minY, maxY)));
            }
            return box(rectangle.getMinX(), rectangle.getMaxX(), minY, maxY);
        }
        if (geometry instanceof GeometryCollection<?> collection && collection.type() == ShapeType.GEOMETRYCOLLECTION) {
            List<Geometry> children = new ArrayList<>(collection.size());
            for (Geometry child : collection) {
                children.add(rectanglesToPolygons(child));
            }
            return new GeometryCollection<>(children);
        }
        return geometry;
    }

    private static Polygon box(double minX, double maxX, double minY, double maxY) {
        return new Polygon(new LinearRing(new double[] { minX, maxX, maxX, minX, minX }, new double[] { minY, minY, maxY, maxY, minY }));
    }

    public BytesRef jtsGeometryToWkb(org.locationtech.jts.geom.Geometry jtsGeometry) {
        if (jtsGeometry instanceof org.locationtech.jts.geom.Point && jtsGeometry.isEmpty()) {
            // Empty Point cannot be represented in WKB in the ES geometry library; use an empty
            // GeometryCollection as the canonical representation of an empty result.
            return wktToWkb("GEOMETRYCOLLECTION EMPTY");
        }
        // Writing the binary directly avoids formatting and re-parsing every coordinate as text. Only two dimensions
        // are written: results of the JTS-based functions never carry Z.
        return new BytesRef(new WKBWriter(2, ByteOrderValues.LITTLE_ENDIAN).write(jtsGeometry));
    }

}
