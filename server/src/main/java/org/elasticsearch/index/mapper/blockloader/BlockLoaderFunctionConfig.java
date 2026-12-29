/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.blockloader;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.geo.GeoBoundingBox;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.lucene.spatial.GeometryDocValueFormat;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Configuration needed to transform loaded values into blocks.
 * {@link MappedFieldType}s will find me in
 * {@link MappedFieldType.BlockLoaderContext#blockLoaderFunctionConfig()} and
 * use this configuration to choose the appropriate implementation for
 * transforming loaded values into blocks.
 */
public interface BlockLoaderFunctionConfig {
    /**
     * Name used in descriptions.
     */
    Function function();

    record JustFunction(Function function) implements BlockLoaderFunctionConfig {}

    /**
     * Configuration for loading time-series metadata fields from {@code _source}.
     * Controls which field types to include (dimensions, metrics, or both) and which dimensions to exclude.
     */
    record TimeSeriesMetadata(boolean loadMetricFields, Set<String> skipFieldNames) implements BlockLoaderFunctionConfig {
        @Override
        public Function function() {
            return Function.TIME_SERIES_METADATA;
        }
    }

    /**
     * Configuration for rounding long values to one of a sorted list of points.
     */
    record RoundToLongs(long[] points) implements BlockLoaderFunctionConfig {
        @Override
        public Function function() {
            return Function.ROUND_TO;
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(points);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof RoundToLongs other && Arrays.equals(points, other.points);
        }
    }

    /**
     * Encodes a decoded {@code geo_point}, given as {@code (x, y)} i.e. longitude then latitude, into a geo-grid cell id.
     * A result of {@code -1} means the point has no cell, which for a bounded grid means it lies outside the bounds;
     * the loader then emits {@code null}, or drops the value for a multi-valued point. Any other result is a valid
     * cell id, which may be negative: geohash at precision ≥ 8 sets bit 63. {@code -1} itself can never be a valid
     * cell id of any grid: a geohash long encoding of {@code -1} would need precision nibble 15 while the maximum is
     * 12, and valid geotile and geohex (H3) cell ids are always non-negative. Encoders for unbounded grids never
     * return {@code -1}, so the same check applies to all grids.
     * <p>
     * Implementations are supplied by the caller (ES|QL) because the grid libraries, in particular H3 for
     * {@code geohex}, are not all available to the server module. An encoder may keep per-instance scratch state, so the
     * loader obtains a fresh one from {@link GeoGrid#encoders()} for every reader it creates.
     */
    @FunctionalInterface
    interface GeoGridEncoder {
        long encode(double longitude, double latitude);
    }

    /**
     * Computes the geo-grid cells intersecting a {@code geo_shape}, given the binary doc value of the field, which
     * holds the indexed triangle tree of all shapes in the document. The result may be truncated to a maximum number
     * of cells, in which case the warning given when the tiler was {@link GeoGridShapeTilerFactory created} is used.
     * Like {@link GeoGridEncoder} the implementation is supplied by the caller (ES|QL), which keeps the algorithm and
     * the cell order identical to evaluating the function on a loaded shape.
     */
    @FunctionalInterface
    interface GeoGridShapeTiler {
        long[] cells(BytesRef encodedShape) throws IOException;
    }

    /**
     * Creates a {@link GeoGridShapeTiler} for one reader. The warnings, when not null, receive a warning if the cells
     * of a shape are truncated. The tiler reads doc values written in {@code format}, the format of the field being
     * loaded. Tilers may keep scratch state, so one is created per reader.
     */
    @FunctionalInterface
    interface GeoGridShapeTilerFactory {
        GeoGridShapeTiler create(@Nullable Warnings warnings, GeometryDocValueFormat format);
    }

    /**
     * Configuration for loading {@code geo_point} or {@code geo_shape} doc values directly as geo-grid cell ids
     * ({@code ST_GEOHASH}, {@code ST_GEOTILE} or {@code ST_GEOHEX}), optionally restricted to the cells intersecting
     * {@code bounds}. Points use {@link #encoders()} and shapes {@link #shapeTilers()}. Equality deliberately ignores
     * both: they are fully determined by the function, precision and bounds.
     */
    record GeoGrid(
        Function function,
        int precision,
        @Nullable GeoBoundingBox bounds,
        Supplier<GeoGridEncoder> encoders,
        GeoGridShapeTilerFactory shapeTilers
    ) implements BlockLoaderFunctionConfig {
        public GeoGrid {
            if (function != Function.ST_GEOHASH && function != Function.ST_GEOTILE && function != Function.ST_GEOHEX) {
                throw new IllegalArgumentException("not a geo-grid function [" + function + "]");
            }
        }

        @Override
        public int hashCode() {
            // Enum hashCode is identity based; use the name so the hash is stable across JVMs (it ends up in attribute names).
            return Objects.hash(function.name(), precision, bounds);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof GeoGrid other
                && function == other.function
                && precision == other.precision
                && Objects.equals(bounds, other.bounds);
        }
    }

    /**
     * Transforms a geometry reconstructed from {@code geo_shape} or {@code shape} doc values into the WKB of the
     * result, or {@code null} if the result is null. Like {@link GeoGridEncoder} the implementation is supplied by the
     * caller (ES|QL), which owns the geometry libraries, such as JTS, that the server module does not depend on.
     */
    @FunctionalInterface
    interface GeometryTransformer {
        @Nullable
        BytesRef transform(Geometry geometry);
    }

    /**
     * Creates a {@link GeometryTransformer} for one reader. The warnings, when not null, receive a warning if the
     * transformation of a geometry fails, in which case the result is null. Transformers may keep scratch state,
     * so one is created per reader.
     */
    @FunctionalInterface
    interface GeometryTransformerFactory {
        GeometryTransformer create(@Nullable Warnings warnings);
    }

    /**
     * Configuration for loading {@code geo_shape} or {@code shape} doc values as a geometry transformed by a function
     * such as {@code ST_SIMPLIFY} or {@code ST_BUFFER}, so the geometry is never read from {@code _source} nor
     * materialised as WKB before being transformed. Only supported by fields whose doc values can reconstruct the
     * indexed geometry. The {@code options} are a canonical description of any further arguments of the function, such
     * as the buffer style, or empty if it has none. Equality deliberately ignores the transformers: they are fully
     * determined by the function, parameter and options.
     */
    record GeometryTransform(Function function, double parameter, String options, GeometryTransformerFactory transformers)
        implements
            BlockLoaderFunctionConfig {
        public GeometryTransform {
            if (function != Function.ST_SIMPLIFY && function != Function.ST_SIMPLIFYPRESERVETOPOLOGY && function != Function.ST_BUFFER) {
                throw new IllegalArgumentException("not a geometry transform function [" + function + "]");
            }
            if (options == null) {
                throw new IllegalArgumentException("options must not be null, use an empty string for none");
            }
        }

        public GeometryTransform(Function function, double parameter, GeometryTransformerFactory transformers) {
            this(function, parameter, "", transformers);
        }

        @Override
        public int hashCode() {
            // Enum hashCode is identity based; use the name so the hash is stable across JVMs (it ends up in attribute names).
            return Objects.hash(function.name(), parameter, options);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof GeometryTransform other
                && function == other.function
                && Double.compare(parameter, other.parameter) == 0
                && options.equals(other.options);
        }
    }

    /**
     * Configuration for loading the best-matching chunks of a {@code semantic_text} field (the chunk mode of {@code TOP_SNIPPETS}).
     * It lives in the server module so that both ES|QL and the inference plugin can use it. The {@code queryBuilder} is
     * {@code null} until the query has been resolved, and the {@code clusterAlias} is {@code null} until the data node
     * sets it.
     * <p>
     * The builder is compared by identity. A rewritten builder can be {@code equals} to the one it replaces, and plan
     * transforms keep the old node when the new one is equal, so value equality could keep the rewrite from taking effect.
     * <p>
     * The {@code tags} are {@code null} unless the call asks for highlighting.
     * <p>
     * The {@code queryText} is only needed on the coordinator, to build the builder. It is not sent once the builder is
     * resolved, so a copy read from the wire after resolution has a {@code null} text.
     * <p>
     * The constructor validates its arguments although the analyzer only passes validated {@code TOP_SNIPPETS} options:
     * a violation is a bug, and it should fail where the config is made, not midway through reading a plan on a data node.
     */
    record SemanticChunks(
        int numChunks,
        boolean scoreOrder,
        @Nullable HighlightTags tags,
        @Nullable String queryText,
        @Nullable QueryBuilder queryBuilder,
        @Nullable String clusterAlias
    ) implements BlockLoaderFunctionConfig {
        public SemanticChunks {
            if (numChunks <= 0) {
                throw new IllegalArgumentException("numChunks must be positive, got [" + numChunks + "]");
            }
            if (queryText == null && queryBuilder == null) {
                throw new IllegalArgumentException("either the query text or its resolved builder is required");
            }
        }

        /**
         * The tags the loader wraps each whole chunk in. A stored chunk is picked by the field's embeddings, not by the words it
         * shares with the query, so there are no matched terms to mark. With {@code html} the chunk's text is escaped before it is
         * wrapped, as the {@code html} encoder of lexical snippets does, and the tags are not.
         */
        public record HighlightTags(String preTag, String postTag, boolean html) {
            public HighlightTags {
                Objects.requireNonNull(preTag, "preTag");
                Objects.requireNonNull(postTag, "postTag");
            }
        }

        @Override
        public Function function() {
            return Function.SEMANTIC_CHUNKS;
        }

        public SemanticChunks withClusterAlias(String newClusterAlias) {
            return new SemanticChunks(numChunks, scoreOrder, tags, queryText, queryBuilder, newClusterAlias);
        }

        @Override
        public int hashCode() {
            return Objects.hash(numChunks, scoreOrder, tags, queryText, System.identityHashCode(queryBuilder), clusterAlias);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof SemanticChunks other
                && numChunks == other.numChunks
                && scoreOrder == other.scoreOrder
                && Objects.equals(tags, other.tags)
                && Objects.equals(queryText, other.queryText)
                && queryBuilder == other.queryBuilder
                && Objects.equals(clusterAlias, other.clusterAlias);
        }
    }

    enum Function {
        AMD_COUNT,
        AMD_DEFAULT,
        AMD_MAX,
        AMD_MIN,
        AMD_SUM,
        BYTE_LENGTH,
        MV_MAX,
        MV_MIN,
        LENGTH,
        ROUND_TO,
        ST_BUFFER,
        ST_GEOHASH,
        ST_GEOTILE,
        ST_GEOHEX,
        ST_SIMPLIFY,
        ST_SIMPLIFYPRESERVETOPOLOGY,
        V_COSINE,
        V_DOT_PRODUCT,
        V_HAMMING,
        V_L1NORM,
        V_L2NORM,
        TIME_SERIES_METADATA,
        EXTRACT_FLATTENED_SUBFIELD,
        /** Whether the field has a value, loaded without reading the value. Backs {@code field IS NOT NULL}. */
        IS_NOT_NULL,
        SEMANTIC_CHUNKS
    }
}
