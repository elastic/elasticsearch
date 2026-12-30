/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.spatial;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateFilter;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.io.ParseException;

import java.io.IOException;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.UNSPECIFIED;

/**
 * Shared block-processing logic for spatial functions that transform a geometry with a double parameter
 * (e.g. ST_SIMPLIFY, ST_SIMPLIFYPRESERVETOPOLOGY, ST_BUFFER).
 */
class SpatialGeometryBlockProcessor {
    private final SpatialCoordinateTypes spatialCoordinateType;
    private final GeometryFactory geometryFactory = new GeometryFactory();
    private final BiFunction<Geometry, Double, Geometry> operation;

    SpatialGeometryBlockProcessor(SpatialCoordinateTypes spatialCoordinateType, BiFunction<Geometry, Double, Geometry> operation) {
        this.spatialCoordinateType = spatialCoordinateType;
        this.operation = operation;
    }

    BytesRef processSingleGeometry(BytesRef inputGeometry, double parameter) {
        if (inputGeometry == null) {
            return null;
        }
        try {
            return processSingleGeometry(UNSPECIFIED.wkbToJtsGeometry(inputGeometry), parameter);
        } catch (ParseException e) {
            throw new IllegalArgumentException("could not parse the geometry expression: " + e);
        }
    }

    BytesRef processSingleGeometry(Geometry jtsGeometry, double parameter) {
        return processQuantizedGeometry(quantize(jtsGeometry), parameter);
    }

    private BytesRef processQuantizedGeometry(Geometry jtsGeometry, double parameter) {
        Geometry result = applyOperation(jtsGeometry, parameter);
        return UNSPECIFIED.jtsGeometryToWkb(result);
    }

    /**
     * Creates transformers that apply the operation to geometries reconstructed from shape doc values, for functions that
     * are fused into loading those doc values. The coordinates are copied straight into JTS, without an intermediate
     * WKB encoding, and a geometry that cannot be transformed registers a warning and becomes null, as in the evaluators.
     * Doc-values coordinates are already on the Lucene grid, so they are not quantized again.
     */
    BlockLoaderFunctionConfig.GeometryTransformerFactory transformers(double parameter) {
        return warnings -> {
            JtsGeometryConverter converter = new JtsGeometryConverter(geometryFactory);
            return geometry -> {
                try {
                    return processQuantizedGeometry(converter.toJts(geometry), parameter);
                } catch (IllegalArgumentException e) {
                    if (warnings != null) {
                        warnings.registerException(IllegalArgumentException.class, e.getMessage());
                    }
                    return null;
                }
            };
        };
    }

    void processPoints(BytesRefBlock.Builder builder, int p, LongBlock left, double parameter) throws IOException {
        if (left.isNull(p)) {
            builder.appendNull();
        } else {
            final Geometry jtsGeometry = asJtsMultiPoint(left, p, spatialCoordinateType::longAsPoint);
            Geometry result = applyOperation(jtsGeometry, parameter);
            builder.appendBytesRef(UNSPECIFIED.jtsGeometryToWkb(result));
        }
    }

    void processGeometries(BytesRefBlock.Builder builder, int p, BytesRefBlock left, double parameter) {
        if (left.isNull(p)) {
            builder.appendNull();
        } else {
            builder.appendBytesRef(processSingleGeometry(asJtsGeometry(left, p), parameter));
        }
    }

    /**
     * Snap coordinates to the Lucene encoding grid in place, so results match whether the input came from source or
     * from (already quantized) doc-values. A no-op for {@link SpatialCoordinateTypes#UNSPECIFIED}.
     * <p>
     * Source can hold coordinates the grid cannot encode, such as the longitude 190 of a line that crosses the dateline,
     * which the indexer splits at the dateline. Those coordinates are left as they are, since the doc-values form of such
     * a shape differs anyway, and failing would turn a valid shape into a null.
     */
    Geometry quantize(Geometry jtsGeometry) {
        if (spatialCoordinateType != UNSPECIFIED) {
            jtsGeometry.apply((CoordinateFilter) coord -> {
                long encoded;
                try {
                    encoded = spatialCoordinateType.pointAsLong(coord.x, coord.y);
                } catch (IllegalArgumentException e) {
                    return;
                }
                coord.x = spatialCoordinateType.decodeX(encoded);
                coord.y = spatialCoordinateType.decodeY(encoded);
            });
            jtsGeometry.geometryChanged();
        }
        return jtsGeometry;
    }

    @SuppressForbidden(reason = "TODO: port JTS TaggedLineStringSimplifier to iterative form; recursion depth cannot be tracked from here")
    private Geometry applyOperation(Geometry jtsGeometry, double parameter) {
        try {
            return operation.apply(jtsGeometry, parameter);
        } catch (StackOverflowError e) {
            // TODO: port JTS's TaggedLineStringSimplifier to an iterative form and remove this catch.
            // This catch exists only for ST_SIMPLIFYPRESERVETOPOLOGY, whose JTS implementation
            // (TopologyPreservingSimplifier -> TaggedLineStringSimplifier) uses call-stack recursion
            // proportional to vertex count. ST_SIMPLIFY already avoids this via the heap-allocated
            // IterativeDouglasPeuckerSimplifier, but doing the same for the topology-preserving variant
            // means reimplementing ~500 lines of topology-aware JTS internals, so it has been deferred.
            // Until then, this is the safety net: after the stack unwinds we cannot be certain all JTS
            // invariants still hold, but the partially-built result is discarded and nothing else shares
            // state with the operation, so converting to a user-facing error is safe here.
            throw new IllegalArgumentException(
                "geometry processing failed due to excessive recursion depth; the geometry has "
                    + jtsGeometry.getNumPoints()
                    + " vertices which may be too complex for the given parameter value. "
                    + "Consider reducing the number of vertices or using a larger tolerance."
            );
        }
    }

    Geometry asJtsMultiPoint(LongBlock valueBlock, int position, Function<Long, Point> decoder) {
        final int firstValueIndex = valueBlock.getFirstValueIndex(position);
        final int valueCount = valueBlock.getValueCount(position);
        if (valueCount == 1) {
            Point point = decoder.apply(valueBlock.getLong(firstValueIndex));
            return geometryFactory.createPoint(new Coordinate(point.getX(), point.getY()));
        }
        final Coordinate[] coordinates = new Coordinate[valueCount];
        for (int i = 0; i < valueCount; i++) {
            Point point = decoder.apply(valueBlock.getLong(firstValueIndex + i));
            coordinates[i] = new Coordinate(point.getX(), point.getY());
        }
        return geometryFactory.createMultiPointFromCoords(coordinates);
    }

    Geometry asJtsGeometry(BytesRefBlock valueBlock, int position) {
        try {
            final int firstValueIndex = valueBlock.getFirstValueIndex(position);
            final int valueCount = valueBlock.getValueCount(position);
            BytesRef scratch = new BytesRef();
            if (valueCount == 1) {
                return UNSPECIFIED.wkbToJtsGeometry(valueBlock.getBytesRef(firstValueIndex, scratch));
            }
            final Geometry[] geometries = new Geometry[valueCount];
            for (int i = 0; i < valueCount; i++) {
                geometries[i] = UNSPECIFIED.wkbToJtsGeometry(valueBlock.getBytesRef(firstValueIndex + i, scratch));
            }
            return geometryFactory.createGeometryCollection(geometries);
        } catch (ParseException e) {
            throw new IllegalArgumentException("could not parse the geometry expression: " + e);
        }
    }

    Geometry asJtsGeometry(List<?> values) {
        try {
            final Geometry[] geometries = new Geometry[values.size()];
            for (int i = 0; i < values.size(); i++) {
                if (values.get(i) instanceof BytesRef inputGeometry) {
                    geometries[i] = UNSPECIFIED.wkbToJtsGeometry(inputGeometry);
                } else {
                    throw new IllegalArgumentException("unsupported list element type: " + values.get(i).getClass().getSimpleName());
                }
            }
            return geometryFactory.createGeometryCollection(geometries);
        } catch (ParseException e) {
            throw new IllegalArgumentException("could not parse the geometry expression: " + e);
        }
    }
}
