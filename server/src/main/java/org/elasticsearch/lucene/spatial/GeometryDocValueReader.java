/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.spatial;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.ByteArrayStreamInput;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.MultiPoint;
import org.elasticsearch.geometry.Point;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * A reusable Geometry doc value reader for one of two binary formats:
 *
 * <p><b>Legacy format</b>:
 * <pre>
 * centroid-x(4) | centroid-y(4) | DimensionalShapeType(1) | sumWeight(VLong) | extent | tree(coordinate deltas)
 * </pre>
 *
 * <p><b>V2 format</b>:
 * <pre>
 * centroid-x(4) | centroid-y(4) | DimensionalShapeType(1) | sumWeight(VLong) | extent |
 * treeLength(VInt) | tree(vertex ordinals) | connectivityLength(VInt) | connectivity | vertexTable
 * </pre>
 * or, for values made only of points:
 * <pre>
 * centroid-x(4) | centroid-y(4) | DimensionalShapeType(1) | sumWeight(VLong) | extent |
 * treeLength(VInt, 0) | vertexTable(points)
 * </pre>
 *
 * <p>The bytes don't say which format they use, so the reader is created for one {@link GeometryDocValueFormat} and
 * must only be given values written in it: the doc-values of one index, or transient values it encoded itself. A V2
 * value made only of points is detected from its zero tree length. In V2, the sum of weights of a
 * {@link DimensionalShapeType#POINT} value is stored as the number of points.
 * Reading the centroid or extent never loads the vertex table, keeping analytics-only access paths fast.
 * The tree and connectivity length prefixes allow the reader to skip to the vertex table at
 * the end (loaded lazily on first tree visit or geometry reconstruction).
 */
public class GeometryDocValueReader {
    private final ByteArrayStreamInput input;
    private final Extent extent;

    private int docValueOffset;
    private BytesRef bytesRef;

    private final GeometryDocValueFormat format;

    /** True if the doc values use the V2 format with vertex table and connectivity. */
    private final boolean v2Format;

    /**
     * True for V2 {@link DimensionalShapeType#POINT} values, whose sum of weights is stored as a count of points. Only
     * these can be made only of points, so lines and polygons never check for the points-only layout.
     */
    private boolean v2PointType;

    /** True once extent has been parsed. */
    private boolean extentLoaded;

    /** Position right after the extent in the byte array. */
    private int afterExtentOffset;

    /** Offset of the tree data within the byte array. Set after extent is loaded (V2: after treeLength; legacy: right after extent). */
    private int treeOffset;
    /** Length of the tree data in bytes (V2 only). Zero for values made only of points, which have no tree. */
    private int treeLength;

    /** Lazily loaded vertex table (V2 only). Null until first needed. */
    private VertexLookupTable vertexTable;

    /** Position of the connectivity data (V2 only). Set when vertex table is loaded. */
    private int connectivityOffset;

    /**
     * @param format the format of every value this reader will be {@link #reset} to
     */
    public GeometryDocValueReader(GeometryDocValueFormat format) {
        this.extent = new Extent();
        this.input = new ByteArrayStreamInput();
        this.format = format;
        this.v2Format = format == GeometryDocValueFormat.V2;
    }

    /**
     * Reset the reader for a new document's doc-value bytes.
     */
    public void reset(BytesRef bytesRef) throws IOException {
        this.bytesRef = bytesRef;
        this.input.reset(bytesRef.bytes, bytesRef.offset, bytesRef.length);
        docValueOffset = bytesRef.offset;
        extentLoaded = false;
        afterExtentOffset = 0;
        treeOffset = 0;
        treeLength = 0;
        vertexTable = null;
        connectivityOffset = 0;
        // The DimensionalShapeType byte sits at offset 8
        v2PointType = v2Format && bytesRef.bytes[docValueOffset + 8] == DimensionalShapeType.POINT.ordinal();
    }

    // ---- Centroid header: accessible at fixed offsets, no parsing needed ----

    public int getCentroidX() throws IOException {
        input.setPosition(docValueOffset);
        return input.readInt();
    }

    public int getCentroidY() throws IOException {
        input.setPosition(docValueOffset + 4);
        return input.readInt();
    }

    public DimensionalShapeType getDimensionalShapeType() {
        input.setPosition(docValueOffset + 8);
        return DimensionalShapeType.readFrom(input);
    }

    public double getSumCentroidWeight() throws IOException {
        input.setPosition(docValueOffset + 9);
        long sumWeight = input.readVLong();
        return v2PointType ? sumWeight : Double.longBitsToDouble(sumWeight);
    }

    // ---- Extent: parsed once, does NOT load vertex table ----

    /**
     * Returns the bounding box extent. Parsed lazily on first call after reset.
     * Does not load the vertex table.
     */
    public Extent getExtent() throws IOException {
        ensureExtentLoaded();
        return extent;
    }

    private void ensureExtentLoaded() throws IOException {
        if (extentLoaded == false) {
            getSumCentroidWeight(); // positions input after the VLong sumWeight
            Extent.readFromCompressed(input, extent);
            afterExtentOffset = input.getPosition();
            if (v2Format) {
                // V2: tree length prefix sits between extent and tree
                treeLength = input.readVInt();
                treeOffset = input.getPosition();
                assert treeOffset + treeLength <= bytesRef.offset + bytesRef.length
                    : "tree length [" + treeLength + "] overruns the value, which may not be in the V2 format";
            } else {
                // Legacy: tree starts right after extent
                treeOffset = afterExtentOffset;
            }
            extentLoaded = true;
        }
    }

    // ---- Vertex table: loaded lazily (V2 only), skipped for extent-only reads ----

    private void ensureVertexTableLoaded() throws IOException {
        if (vertexTable == null) {
            ensureExtentLoaded();
            if (v2Format == false) {
                throw new UnsupportedOperationException("Vertex table is not available in legacy doc-value format");
            }
            if (v2PointType && treeLength == 0) {
                input.setPosition(treeOffset);
                vertexTable = VertexLookupTable.readPointsFrom(input, bytesRef.bytes, extent);
                return;
            }
            // V2 layout after tree: connectivityLength(VInt) | connectivity | vertexTable
            input.setPosition(treeOffset + treeLength);
            int connectivityLength = input.readVInt();
            connectivityOffset = input.getPosition();
            input.setPosition(connectivityOffset + connectivityLength);
            vertexTable = VertexLookupTable.readFrom(input, bytesRef.bytes, extent);
        }
    }

    /**
     * True for V2 values made only of points, which have no triangle tree and hold their points in the vertex table in
     * Morton order. Visiting them therefore starts at a corner of the extent, where a tree would start at its root.
     */
    public boolean isPointsOnly() throws IOException {
        ensureExtentLoaded();
        return v2PointType && treeLength == 0;
    }

    /**
     * Returns the vertex lookup table. Only available in V2 format.
     */
    public VertexLookupTable getVertexTable() throws IOException {
        ensureVertexTableLoaded();
        return vertexTable;
    }

    // ---- Tree visitation ----

    /**
     * Visit the triangle tree with the provided visitor.
     * For V2 format, the vertex table is loaded on first call (lazy). V2 values made only of points have no
     * tree, so their points are visited from the vertex table, skipping blocks of points the visitor rejects.
     * For legacy format, coordinates are read inline from the tree.
     */
    public void visit(TriangleTreeVisitor visitor) throws IOException {
        ensureExtentLoaded();
        int thisMaxX = extent.maxX();
        int thisMinX = extent.minX();
        int thisMaxY = extent.maxY();
        int thisMinY = extent.minY();
        if (visitor.push(thisMinX, thisMinY, thisMaxX, thisMaxY) == false) {
            return;
        }
        if (v2Format) {
            if (v2PointType && treeLength == 0) {
                visitPoints(visitor);
                return;
            }
            ensureVertexTableLoaded();
            input.setPosition(treeOffset);
            V2TriangleTreeReader.visit(input, visitor, thisMaxX, thisMaxY, vertexTable);
        } else {
            input.setPosition(treeOffset);
            TriangleTreeReader.visit(input, visitor, thisMaxX, thisMaxY);
        }
    }

    private void visitPoints(TriangleTreeVisitor visitor) throws IOException {
        if (isSinglePoint()) {
            visitor.visitPoint(extent.minX(), extent.minY());
            visitor.push();
        } else {
            ensureVertexTableLoaded();
            vertexTable.visitPoints(visitor, extent.maxX(), extent.maxY());
        }
    }

    // ---- Geometry reconstruction ----

    /**
     * Reconstructs the geometry from the doc-value. Field mappers store the geometry as normalized by the indexer,
     * which is the geometry that was indexed and that fetching from source returns, so it must not be normalized
     * again (see {@link GeometryConnectivityWriter#writeTo}).
     *
     * <p>For V2 format, reads from the connectivity section. V2 values made only of points
     * are read from the vertex table, as a Point if there is one point and as a MultiPoint
     * otherwise, with the points in the order they are stored (Morton order).
     * For legacy format, point-only geometries (Point, MultiPoint) are reconstructed
     * by visiting the triangle tree, since vertex ordering is irrelevant for points.
     * Returns null for legacy format with non-point geometries.
     *
     * @param encoder the coordinate encoder to decode vertex coordinates
     * @return the reconstructed geometry, or null if not reconstructable
     */
    public Geometry getGeometry(CoordinateEncoder encoder) throws IOException {
        if (v2Format) {
            if (v2PointType) {
                ensureExtentLoaded();
                if (treeLength == 0) {
                    return reconstructPoints(encoder);
                }
            }
            ensureVertexTableLoaded();
            input.setPosition(connectivityOffset);
            return GeometryConnectivityReader.readGeometry(input, vertexTable, encoder);
        }
        // Legacy format: reconstruct point geometries from the triangle tree
        if (getDimensionalShapeType() == DimensionalShapeType.POINT) {
            return reconstructPointsFromTree(encoder);
        }
        return null;
    }

    /**
     * Reconstructs the geometries of a V2 doc-value, one per value of a multi-valued field, in the order they were
     * indexed, so they can be returned the same way as from the source. Values made only of points cannot be told apart,
     * since only their points are stored, so they are returned as the single geometry {@link #getGeometry} returns.
     *
     * @param encoder the coordinate encoder to decode vertex coordinates
     * @return the reconstructed geometries, or null if not reconstructable
     */
    public List<Geometry> getGeometries(CoordinateEncoder encoder) throws IOException {
        if (v2Format && isPointsOnly() == false) {
            ensureVertexTableLoaded();
            input.setPosition(connectivityOffset);
            return GeometryConnectivityReader.readGeometries(input, vertexTable, encoder);
        }
        Geometry geometry = getGeometry(encoder);
        return geometry == null ? null : List.of(geometry);
    }

    /**
     * Whether a V2 value made only of points holds a single point, which is stored as just the count 1, since the point
     * is the minimum of the extent. Avoids building a vertex table for the most common points value.
     */
    private boolean isSinglePoint() {
        return bytesRef.bytes[treeOffset] == 1;
    }

    private Geometry reconstructPoints(CoordinateEncoder encoder) throws IOException {
        if (isSinglePoint()) {
            return new Point(encoder.decodeX(extent.minX()), encoder.decodeY(extent.minY()));
        }
        ensureVertexTableLoaded();
        int numPoints = vertexTable.size();
        double[] x = new double[numPoints];
        double[] y = new double[numPoints];
        vertexTable.decode(0, numPoints, encoder, x, y, 0);
        List<Point> points = new ArrayList<>(numPoints);
        for (int i = 0; i < numPoints; i++) {
            points.add(new Point(x[i], y[i]));
        }
        return new MultiPoint(points);
    }

    /**
     * Reconstructs a Point or MultiPoint geometry by visiting the legacy triangle tree
     * and collecting all point coordinates. Since points have no ordering, the tree
     * contains all the information needed for reconstruction.
     */
    private Geometry reconstructPointsFromTree(CoordinateEncoder encoder) throws IOException {
        List<Point> points = new ArrayList<>();
        visit(new TriangleTreeVisitor() {
            @Override
            public void visitPoint(int x, int y) {
                points.add(new Point(encoder.decodeX(x), encoder.decodeY(y)));
            }

            @Override
            public void visitLine(int aX, int aY, int bX, int bY, byte metadata) {}

            @Override
            public void visitTriangle(int aX, int aY, int bX, int bY, int cX, int cY, byte metadata) {}

            @Override
            public boolean push() {
                return true;
            }

            @Override
            public boolean pushX(int minX) {
                return true;
            }

            @Override
            public boolean pushY(int minY) {
                return true;
            }

            @Override
            public boolean push(int maxX, int maxY) {
                return true;
            }

            @Override
            public boolean push(int minX, int minY, int maxX, int maxY) {
                return true;
            }
        });
        if (points.size() == 1) {
            return points.get(0);
        }
        return new MultiPoint(points);
    }

    public GeometryDocValueFormat format() {
        return format;
    }

    public BytesRef getBytesRef() {
        return bytesRef;
    }
}
