/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.mapper;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.geo.Orientation;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.utils.WellKnownBinary;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.Warnings;
import org.elasticsearch.index.mapper.blockloader.docvalues.BlockDocValuesReader;
import org.elasticsearch.lucene.spatial.CoordinateEncoder;
import org.elasticsearch.lucene.spatial.Extent;
import org.elasticsearch.lucene.spatial.GeometryDocValueFormat;
import org.elasticsearch.lucene.spatial.GeometryDocValueReader;

import java.io.IOException;
import java.nio.ByteOrder;
import java.util.List;
import java.util.Map;

/**
 * Base class for shape field mappers
 */
public abstract class AbstractShapeGeometryFieldMapper<T> extends AbstractGeometryFieldMapper<T> {
    /**
     * Circuit breaker space reserved for each reader. Measured at 1.2kb in a heap dump, 2kb is
     * our overestimate.
     */
    private static final long BLOCK_LOADER_ESTIMATED_SIZE = ByteSizeValue.ofKb(2).getBytes();
    public static final String SOURCE_GEOMETRY_FIELD_NAME_SUFFIX = ".source_geometry";

    public static Parameter<Explicit<Boolean>> coerceParam(boolean coerceByDefault) {
        return Parameter.explicitBoolParam("coerce", true, coerceByDefault);
    }

    private static final Explicit<Orientation> IMPLICIT_RIGHT = new Explicit<>(Orientation.RIGHT, false);

    public static Parameter<Explicit<Orientation>> orientationParam() {
        return new Parameter<>(
            "orientation",
            true,
            () -> IMPLICIT_RIGHT,
            (n, c, o) -> new Explicit<>(Orientation.fromString(o.toString()), true),
            (b, f, v) -> b.field(f, v.value()),
            v -> v.value().toString()
        );
    }

    public abstract static class AbstractShapeGeometryFieldType<T> extends AbstractGeometryFieldType<T> {

        private final Orientation orientation;
        private final IndexVersion indexCreatedVersion;

        protected AbstractShapeGeometryFieldType(
            String name,
            IndexType indexType,
            boolean isStored,
            Parser<T> parser,
            Orientation orientation,
            IndexVersion indexCreatedVersion,
            Map<String, String> meta
        ) {
            super(name, indexType, isStored, parser, null, meta);
            this.orientation = orientation;
            this.indexCreatedVersion = indexCreatedVersion;
        }

        public Orientation orientation() {
            return this.orientation;
        }

        /**
         * The format of this field's doc-values, which follows the version the index was created on. Every reader of
         * them must be created for this format, since the bytes don't record it.
         */
        public GeometryDocValueFormat docValueFormat() {
            return GeometryDocValueFormat.forIndexVersion(indexCreatedVersion);
        }

        /**
         * Returns true if the doc-values for this field use the V2 format that supports
         * geometry reconstruction via {@link GeometryDocValueReader#getGeometry}. Indices
         * created before {@link IndexVersions#GEOMETRY_DOC_VALUES_V2} use the legacy format,
         * which only supports reconstruction of point geometries.
         */
        @Override
        public boolean supportsGeometryDocValueReconstruction() {
            return docValueFormat() == GeometryDocValueFormat.V2;
        }

        @Override
        protected Object nullValueAsSource(T nullValue) {
            // we don't support null value for shapes
            return nullValue;
        }

        protected static class BoundsBlockLoader extends BlockDocValuesReader.DocValuesBlockLoader {
            private final String fieldName;
            private final GeometryDocValueFormat format;

            protected BoundsBlockLoader(String fieldName, GeometryDocValueFormat format) {
                this.fieldName = fieldName;
                this.format = format;
            }

            @Override
            public BlockLoader.ColumnAtATimeReader reader(CircuitBreaker breaker, LeafReaderContext context) throws IOException {
                breaker.addEstimateBytesAndMaybeBreak(BLOCK_LOADER_ESTIMATED_SIZE, "load blocks");
                BinaryDocValues binaryDocValues = context.reader().getBinaryDocValues(fieldName);
                if (binaryDocValues == null) {
                    breaker.addWithoutBreaking(-BLOCK_LOADER_ESTIMATED_SIZE);
                    return ConstantNull.COLUMN_READER;
                }
                return new BoundsReader(breaker, binaryDocValues, format);
            }

            @Override
            public BlockLoader.Builder builder(BlockLoader.BlockFactory factory, int expectedCount) {
                return factory.ints(expectedCount);
            }
        }

        /**
         * Common base of the readers of shape doc values. {@link BinaryDocValues} can only advance, so a reader can only be
         * reused for documents at or after the one it is positioned on, and only from the thread that created it.
         */
        private abstract static class ShapeDocValuesReader implements BlockLoader.ColumnAtATimeReader {
            private final Thread creationThread = Thread.currentThread();
            private final CircuitBreaker breaker;
            protected final BinaryDocValues binaryDocValues;

            private ShapeDocValuesReader(CircuitBreaker breaker, BinaryDocValues binaryDocValues) {
                this.breaker = breaker;
                this.binaryDocValues = binaryDocValues;
            }

            @Override
            public final boolean canReuse(int startingDocID) {
                return creationThread == Thread.currentThread() && binaryDocValues.docID() <= startingDocID;
            }

            @Override
            public final void close() {
                breaker.addWithoutBreaking(-BLOCK_LOADER_ESTIMATED_SIZE);
            }
        }

        private static class BoundsReader extends ShapeDocValuesReader {
            private final GeometryDocValueReader reader;

            private BoundsReader(CircuitBreaker breaker, BinaryDocValues binaryDocValues, GeometryDocValueFormat format) {
                super(breaker, binaryDocValues);
                this.reader = new GeometryDocValueReader(format);
            }

            @Override
            public BlockLoader.Block read(BlockLoader.BlockFactory factory, BlockLoader.Docs docs, int offset, boolean nullsFiltered)
                throws IOException {
                try (var builder = factory.ints(docs.count() - offset)) {
                    for (int i = offset; i < docs.count(); i++) {
                        read(docs.get(i), builder);
                    }
                    return builder.build();
                }
            }

            private void read(int doc, BlockLoader.IntBuilder builder) throws IOException {
                if (binaryDocValues.advanceExact(doc) == false) {
                    builder.appendNull();
                    return;
                }
                reader.reset(binaryDocValues.binaryValue());
                writeExtent(builder, reader.getExtent());
            }

            private void writeExtent(BlockLoader.IntBuilder builder, Extent extent) {
                // We store the 6 values as a single multi-valued field, in the same order as the fields in the Extent class
                builder.beginPositionEntry();
                builder.appendInt(extent.top);
                builder.appendInt(extent.bottom);
                builder.appendInt(extent.negLeft);
                builder.appendInt(extent.negRight);
                builder.appendInt(extent.posLeft);
                builder.appendInt(extent.posRight);
                builder.endPositionEntry();
            }
        }

        /**
         * Block loader for extracting centroid data from shape doc values.
         * Outputs 4 doubles per document: [decoded X, decoded Y, weight, shapeTypeOrdinal]
         */
        protected static class CentroidBlockLoader extends BlockDocValuesReader.DocValuesBlockLoader {
            private final String fieldName;
            private final CoordinateEncoder encoder;
            private final GeometryDocValueFormat format;

            protected CentroidBlockLoader(String fieldName, CoordinateEncoder encoder, GeometryDocValueFormat format) {
                this.fieldName = fieldName;
                this.encoder = encoder;
                this.format = format;
            }

            @Override
            public BlockLoader.ColumnAtATimeReader reader(CircuitBreaker breaker, LeafReaderContext context) throws IOException {
                breaker.addEstimateBytesAndMaybeBreak(BLOCK_LOADER_ESTIMATED_SIZE, "load blocks");
                BinaryDocValues binaryDocValues = context.reader().getBinaryDocValues(fieldName);
                if (binaryDocValues == null) {
                    breaker.addWithoutBreaking(-BLOCK_LOADER_ESTIMATED_SIZE);
                    return ConstantNull.COLUMN_READER;
                }
                return new CentroidReader(breaker, binaryDocValues, encoder, format);
            }

            @Override
            public BlockLoader.Builder builder(BlockLoader.BlockFactory factory, int expectedCount) {
                return factory.doubles(expectedCount);
            }
        }

        private static class CentroidReader extends ShapeDocValuesReader {
            private final GeometryDocValueReader reader;
            private final CoordinateEncoder encoder;

            private CentroidReader(
                CircuitBreaker breaker,
                BinaryDocValues binaryDocValues,
                CoordinateEncoder encoder,
                GeometryDocValueFormat format
            ) {
                super(breaker, binaryDocValues);
                this.reader = new GeometryDocValueReader(format);
                this.encoder = encoder;
            }

            @Override
            public BlockLoader.Block read(BlockLoader.BlockFactory factory, BlockLoader.Docs docs, int offset, boolean nullsFiltered)
                throws IOException {
                try (var builder = factory.doubles(docs.count() - offset)) {
                    for (int i = offset; i < docs.count(); i++) {
                        read(docs.get(i), builder);
                    }
                    return builder.build();
                }
            }

            private void read(int doc, BlockLoader.DoubleBuilder builder) throws IOException {
                if (binaryDocValues.advanceExact(doc) == false) {
                    builder.appendNull();
                    return;
                }
                reader.reset(binaryDocValues.binaryValue());
                writeCentroid(builder);
            }

            private void writeCentroid(BlockLoader.DoubleBuilder builder) throws IOException {
                // We store 4 values as a single multi-valued field: [x, y, weight, shapeTypeOrdinal]
                builder.beginPositionEntry();
                builder.appendDouble(encoder.decodeX(reader.getCentroidX()));
                builder.appendDouble(encoder.decodeY(reader.getCentroidY()));
                builder.appendDouble(reader.getSumCentroidWeight());
                builder.appendDouble(reader.getDimensionalShapeType().ordinal());
                builder.endPositionEntry();
            }
        }

        /**
         * Block loader for extracting both bounds and centroid data from shape doc values.
         * The default implementation outputs 10 doubles per document for geo shapes:
         * [top, bottom, negLeft, negRight, posLeft, posRight, centroidX, centroidY, weight, shapeTypeOrdinal]
         * Subclasses can override writeBounds() for different bounds formats (e.g., cartesian uses 4 values).
         */
        protected static class BoundsAndCentroidBlockLoader extends BlockDocValuesReader.DocValuesBlockLoader {
            private final String fieldName;
            private final CoordinateEncoder encoder;
            private final GeometryDocValueFormat format;

            protected BoundsAndCentroidBlockLoader(String fieldName, CoordinateEncoder encoder, GeometryDocValueFormat format) {
                this.fieldName = fieldName;
                this.encoder = encoder;
                this.format = format;
            }

            @Override
            public BlockLoader.ColumnAtATimeReader reader(CircuitBreaker breaker, LeafReaderContext context) throws IOException {
                breaker.addEstimateBytesAndMaybeBreak(BLOCK_LOADER_ESTIMATED_SIZE, "load blocks");
                BinaryDocValues binaryDocValues = context.reader().getBinaryDocValues(fieldName);
                if (binaryDocValues == null) {
                    breaker.addWithoutBreaking(-BLOCK_LOADER_ESTIMATED_SIZE);
                    return ConstantNull.COLUMN_READER;
                }
                return new BoundsAndCentroidReader(breaker, binaryDocValues, encoder, this);
            }

            @Override
            public BlockLoader.Builder builder(BlockLoader.BlockFactory factory, int expectedCount) {
                return factory.doubles(expectedCount);
            }

            /**
             * Writes the bounds portion of the combined output.
             * Default implementation writes 6 values for geo shapes: [top, bottom, negLeft, negRight, posLeft, posRight].
             * Subclasses can override for different formats (e.g., cartesian uses 4 values).
             */
            protected void writeBounds(BlockLoader.DoubleBuilder builder, Extent extent) {
                builder.appendDouble(extent.top);
                builder.appendDouble(extent.bottom);
                builder.appendDouble(extent.negLeft);
                builder.appendDouble(extent.negRight);
                builder.appendDouble(extent.posLeft);
                builder.appendDouble(extent.posRight);
            }
        }

        private static class BoundsAndCentroidReader extends ShapeDocValuesReader {
            private final GeometryDocValueReader reader;
            private final CoordinateEncoder encoder;
            private final BoundsAndCentroidBlockLoader loader;

            private BoundsAndCentroidReader(
                CircuitBreaker breaker,
                BinaryDocValues binaryDocValues,
                CoordinateEncoder encoder,
                BoundsAndCentroidBlockLoader loader
            ) {
                super(breaker, binaryDocValues);
                this.reader = new GeometryDocValueReader(loader.format);
                this.encoder = encoder;
                this.loader = loader;
            }

            @Override
            public BlockLoader.Block read(BlockLoader.BlockFactory factory, BlockLoader.Docs docs, int offset, boolean nullsFiltered)
                throws IOException {
                try (var builder = factory.doubles(docs.count() - offset)) {
                    for (int i = offset; i < docs.count(); i++) {
                        read(docs.get(i), builder);
                    }
                    return builder.build();
                }
            }

            private void read(int doc, BlockLoader.DoubleBuilder builder) throws IOException {
                if (binaryDocValues.advanceExact(doc) == false) {
                    builder.appendNull();
                    return;
                }
                reader.reset(binaryDocValues.binaryValue());
                writeBoundsAndCentroid(builder, reader.getExtent());
            }

            private void writeBoundsAndCentroid(BlockLoader.DoubleBuilder builder, Extent extent) throws IOException {
                builder.beginPositionEntry();
                // Write bounds using the loader's implementation (may vary by shape type)
                loader.writeBounds(builder, extent);
                // Centroid (4 values) - decoded coordinates, weight, and type ordinal
                builder.appendDouble(encoder.decodeX(reader.getCentroidX()));
                builder.appendDouble(encoder.decodeY(reader.getCentroidY()));
                builder.appendDouble(reader.getSumCentroidWeight());
                builder.appendDouble(reader.getDimensionalShapeType().ordinal());
                builder.endPositionEntry();
            }
        }

        /**
         * Block loader that reconstructs geometry from binary doc-values and returns WKB-encoded bytes.
         * Used when the optimizer determines that reading from doc-values is sufficient (e.g. when the
         * field is consumed by a function like ST_SIMPLIFY rather than returned directly). When created with a
         * {@link BlockLoaderFunctionConfig.GeometryTransform}, the reconstructed geometry is instead handed to the
         * transformer of that config, fusing the function into the load. Only the {@link GeometryDocValueFormat#V2} format
         * can be reconstructed, so this must only be used for fields that {@link #supportsGeometryDocValueReconstruction}.
         */
        protected static class GeometryBlockLoader extends BlockDocValuesReader.DocValuesBlockLoader {
            private final String fieldName;
            private final CoordinateEncoder encoder;
            @Nullable
            private final BlockLoaderFunctionConfig.GeometryTransform transform;
            @Nullable
            private final Warnings warnings;

            protected GeometryBlockLoader(String fieldName, CoordinateEncoder encoder) {
                this(fieldName, encoder, null, null);
            }

            protected GeometryBlockLoader(
                String fieldName,
                CoordinateEncoder encoder,
                @Nullable BlockLoaderFunctionConfig.GeometryTransform transform,
                @Nullable Warnings warnings
            ) {
                this.fieldName = fieldName;
                this.encoder = encoder;
                this.transform = transform;
                this.warnings = warnings;
            }

            @Override
            public BlockLoader.ColumnAtATimeReader reader(CircuitBreaker breaker, LeafReaderContext context) throws IOException {
                breaker.addEstimateBytesAndMaybeBreak(BLOCK_LOADER_ESTIMATED_SIZE, "load blocks");
                boolean success = false;
                try {
                    BinaryDocValues binaryDocValues = context.reader().getBinaryDocValues(fieldName);
                    if (binaryDocValues == null) {
                        return ConstantNull.COLUMN_READER;
                    }
                    // Transformers may carry scratch state, so every reader gets its own
                    var transformer = transform == null ? null : transform.transformers().create(warnings);
                    var reader = new GeometryReader(breaker, binaryDocValues, encoder, transformer);
                    success = true;
                    return reader;
                } finally {
                    if (success == false) {
                        breaker.addWithoutBreaking(-BLOCK_LOADER_ESTIMATED_SIZE);
                    }
                }
            }

            @Override
            public BlockLoader.Builder builder(BlockLoader.BlockFactory factory, int expectedCount) {
                return factory.bytesRefs(expectedCount);
            }

            @Override
            public String toString() {
                return transform == null
                    ? "GeometryFromShapeDocValues[" + fieldName + "]"
                    : "GeometryTransformFromShapeDocValues[" + fieldName + ", " + transform.function() + "]";
            }
        }

        /**
         * Without a transform, each value of a multi-valued field is loaded as its own WKB value, the same as from the
         * source, so consumers such as {@code VALUES} see the same values. A transform receives all values of a document
         * as one collection, the same as the evaluator builds from multi-valued input.
         */
        private static class GeometryReader extends ShapeDocValuesReader {
            private final GeometryDocValueReader reader = new GeometryDocValueReader(GeometryDocValueFormat.V2);
            private final CoordinateEncoder encoder;
            @Nullable
            private final BlockLoaderFunctionConfig.GeometryTransformer transformer;

            private GeometryReader(
                CircuitBreaker breaker,
                BinaryDocValues binaryDocValues,
                CoordinateEncoder encoder,
                @Nullable BlockLoaderFunctionConfig.GeometryTransformer transformer
            ) {
                super(breaker, binaryDocValues);
                this.encoder = encoder;
                this.transformer = transformer;
            }

            @Override
            public BlockLoader.Block read(BlockLoader.BlockFactory factory, BlockLoader.Docs docs, int offset, boolean nullsFiltered)
                throws IOException {
                try (var builder = factory.bytesRefs(docs.count() - offset)) {
                    for (int i = offset; i < docs.count(); i++) {
                        read(docs.get(i), builder);
                    }
                    return builder.build();
                }
            }

            private void read(int doc, BlockLoader.BytesRefBuilder builder) throws IOException {
                if (binaryDocValues.advanceExact(doc) == false) {
                    builder.appendNull();
                    return;
                }
                reader.reset(binaryDocValues.binaryValue());
                if (transformer == null) {
                    readValues(builder);
                    return;
                }
                Geometry geometry = reader.getGeometry(encoder);
                if (geometry == null) {
                    builder.appendNull();
                    return;
                }
                BytesRef result = transformer.transform(geometry);
                if (result == null) {
                    builder.appendNull();
                } else {
                    builder.appendBytesRef(result);
                }
            }

            private void readValues(BlockLoader.BytesRefBuilder builder) throws IOException {
                List<Geometry> geometries = reader.getGeometries(encoder);
                if (geometries == null || geometries.isEmpty()) {
                    builder.appendNull();
                    return;
                }
                if (geometries.size() == 1) {
                    builder.appendBytesRef(toWkb(geometries.get(0)));
                    return;
                }
                builder.beginPositionEntry();
                for (Geometry geometry : geometries) {
                    builder.appendBytesRef(toWkb(geometry));
                }
                builder.endPositionEntry();
            }

            private static BytesRef toWkb(Geometry geometry) {
                return new BytesRef(WellKnownBinary.toWKB(geometry, ByteOrder.LITTLE_ENDIAN));
            }

            @Override
            public String toString() {
                return "GeometryFromShapeDocValues";
            }
        }
    }

    protected Explicit<Boolean> coerce;
    protected Explicit<Orientation> orientation;

    protected AbstractShapeGeometryFieldMapper(
        String simpleName,
        MappedFieldType mappedFieldType,
        BuilderParams builderParams,
        Explicit<Boolean> ignoreMalformed,
        Explicit<Boolean> coerce,
        Explicit<Boolean> ignoreZValue,
        Explicit<Orientation> orientation,
        Parser<T> parser
    ) {
        super(simpleName, mappedFieldType, builderParams, ignoreMalformed, ignoreZValue, parser);
        this.coerce = coerce;
        this.orientation = orientation;
    }

    public boolean coerce() {
        return coerce.value();
    }

    public Orientation orientation() {
        return orientation.value();
    }
}
