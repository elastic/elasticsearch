/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.spatial.index.mapper;

import org.apache.lucene.document.XYShape;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.search.Query;
import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.geo.GeometryFormatterFactory;
import org.elasticsearch.common.geo.GeometryParser;
import org.elasticsearch.common.geo.Orientation;
import org.elasticsearch.common.geo.ShapeRelation;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.ScriptDocValues;
import org.elasticsearch.index.mapper.AbstractShapeGeometryFieldMapper;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.CompositeSyntheticFieldLoader;
import org.elasticsearch.index.mapper.DocumentParserContext;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.Warnings;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.lucene.spatial.BinaryShapeDocValuesField;
import org.elasticsearch.lucene.spatial.CartesianShapeIndexer;
import org.elasticsearch.lucene.spatial.CoordinateEncoder;
import org.elasticsearch.lucene.spatial.Extent;
import org.elasticsearch.lucene.spatial.GeometryDocValueFormat;
import org.elasticsearch.lucene.spatial.XYQueriesUtils;
import org.elasticsearch.script.field.AbstractScriptFieldFactory;
import org.elasticsearch.script.field.DocValuesScriptFieldFactory;
import org.elasticsearch.script.field.Field;
import org.elasticsearch.xpack.spatial.common.CartesianBoundingBox;
import org.elasticsearch.xpack.spatial.common.CartesianPoint;
import org.elasticsearch.xpack.spatial.index.fielddata.CartesianShapeValues;
import org.elasticsearch.xpack.spatial.index.fielddata.plain.AbstractAtomicCartesianShapeFieldData;
import org.elasticsearch.xpack.spatial.index.fielddata.plain.CartesianShapeIndexFieldData;
import org.elasticsearch.xpack.spatial.search.aggregations.support.CartesianShapeValuesSourceType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.Function;

/**
 * FieldMapper for indexing cartesian {@link XYShape}s.
 * <p>
 * Format supported:
 * <p>
 * "field" : {
 * "type" : "polygon",
 * "coordinates" : [
 * [ [1050.0, -1000.0], [1051.0, -1000.0], [1051.0, -1001.0], [1050.0, -1001.0], [1050.0, -1000.0] ]
 * ]
 * }
 * <p>
 * or:
 * <p>
 * "field" : "POLYGON ((1050.0 -1000.0, 1051.0 -1000.0, 1051.0 -1001.0, 1050.0 -1001.0, 1050.0 -1000.0))
 */
public class ShapeFieldMapper extends AbstractShapeGeometryFieldMapper<Geometry> {
    public static final String CONTENT_TYPE = "shape";

    public static class Builder extends FieldMapper.Builder {

        final Parameter<Boolean> indexed = Parameter.indexParam(true);
        final Parameter<Boolean> hasDocValues;

        private final IndexVersion version;
        final Parameter<Explicit<Boolean>> ignoreMalformed;
        final Parameter<Explicit<Boolean>> ignoreZValue = ignoreZValueParam();
        final Parameter<Explicit<Boolean>> coerce;
        final Parameter<Explicit<Orientation>> orientation = orientationParam();

        final Parameter<Map<String, String>> meta = Parameter.metaParam();

        public Builder(String name, IndexVersion version, boolean ignoreMalformedByDefault, boolean coerceByDefault) {
            super(name);
            this.version = version;
            this.ignoreMalformed = ignoreMalformedParam(ignoreMalformedByDefault);
            this.coerce = coerceParam(coerceByDefault);
            this.hasDocValues = Parameter.docValuesParam(IndexVersions.V_8_4_0.onOrBefore(version));
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] { indexed, hasDocValues, ignoreMalformed, ignoreZValue, coerce, orientation, meta };
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        @Override
        public ShapeFieldMapper build(MapperBuilderContext context) {
            if (multiFieldsBuilder.hasMultiFields()) {
                /*
                 * We have no plans to fail on multifields because it isn't worth breaking
                 * even the tiny fraction of users.
                 */
                DEPRECATION_LOGGER.warn(
                    DeprecationCategory.MAPPINGS,
                    "shape_multifields",
                    "Adding multifields to [shape] mappers has no effect"
                );
            }
            GeometryParser geometryParser = new GeometryParser(
                orientation.get().value().getAsBoolean(),
                coerce.get().value(),
                ignoreZValue.get().value()
            );
            Parser<Geometry> parser = new ShapeParser(geometryParser);
            ShapeFieldType ft = new ShapeFieldType(
                context.buildFullName(leafName()),
                indexed.get(),
                hasDocValues.get(),
                orientation.get().value(),
                parser,
                context.isSourceSynthetic(),
                context.isStrictColumnar(),
                version,
                meta.get()
            );
            return new ShapeFieldMapper(leafName(), ft, builderParams(this, context), parser, this);
        }
    }

    public static final TypeParser PARSER = new TypeParser(
        (n, c) -> new Builder(
            n,
            c.indexVersionCreated(),
            IGNORE_MALFORMED_SETTING.get(c.getSettings()),
            COERCE_SETTING.get(c.getSettings())
        )
    );

    public static final class ShapeFieldType extends AbstractShapeGeometryFieldType<Geometry> implements ShapeQueryable {
        private final boolean isSyntheticSource;
        private final boolean isColumnar;

        public ShapeFieldType(
            String name,
            boolean indexed,
            boolean hasDocValues,
            Orientation orientation,
            Parser<Geometry> parser,
            boolean isSyntheticSource,
            IndexVersion indexCreatedVersion,
            Map<String, String> meta
        ) {
            this(name, indexed, hasDocValues, orientation, parser, isSyntheticSource, false, indexCreatedVersion, meta);
        }

        public ShapeFieldType(
            String name,
            boolean indexed,
            boolean hasDocValues,
            Orientation orientation,
            Parser<Geometry> parser,
            boolean isSyntheticSource,
            boolean isColumnar,
            IndexVersion indexCreatedVersion,
            Map<String, String> meta
        ) {
            super(name, IndexType.points(indexed, hasDocValues), false, parser, orientation, indexCreatedVersion, meta);
            this.isSyntheticSource = isSyntheticSource;
            this.isColumnar = isColumnar;
        }

        /** True in strict columnar index modes, where the source geometries are kept in a field-owned doc value. */
        public boolean isColumnar() {
            return isColumnar;
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            failIfNoDocValues();
            return (a, b) -> new CartesianShapeIndexFieldData(
                name(),
                docValueFormat(),
                CartesianShapeValuesSourceType.instance(),
                ShapeFieldMapper.CartesianShapeDocValuesField::new
            );
        }

        @Override
        public Query shapeQuery(Geometry shape, String fieldName, ShapeRelation relation, SearchExecutionContext context) {
            failIfNotIndexedNorDocValuesFallback(context);
            // CONTAINS queries are not supported by VECTOR strategy for indices created before version 7.5.0 (Lucene 8.3.0);
            if (relation == ShapeRelation.CONTAINS && context.indexVersionCreated().before(IndexVersions.V_7_5_0)) {
                throw new QueryShardException(
                    context,
                    ShapeRelation.CONTAINS + " query relation not supported for Field [" + fieldName + "]."
                );
            }
            try {
                return XYQueriesUtils.toXYShapeQuery(shape, fieldName, relation, indexType(), docValueFormat());
            } catch (IllegalArgumentException e) {
                throw new QueryShardException(context, "Exception creating query on Field [" + fieldName + "] " + e.getMessage(), e);
            }
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        protected Function<List<Geometry>, List<Object>> getFormatter(String format) {
            return GeometryFormatterFactory.getFormatter(format, Function.identity());
        }

        @Override
        public boolean supportsBlockLoaderConfig(BlockLoaderFunctionConfig config, FieldExtractPreference preference) {
            // Geometry transforms need doc values that can reconstruct the original geometry
            return hasDocValues()
                && config instanceof BlockLoaderFunctionConfig.GeometryTransform
                && supportsGeometryDocValueReconstruction();
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            BlockLoaderFunctionConfig config = blContext.blockLoaderFunctionConfig();
            if (config != null) {
                // supportsBlockLoaderConfig gates which configs are accepted, so anything else here is a programming error
                if (hasDocValues() == false) {
                    throw new UnsupportedOperationException("function fusing only supported for doc values");
                }
                return switch (config.function()) {
                    case ST_SIMPLIFY, ST_SIMPLIFYPRESERVETOPOLOGY, ST_BUFFER -> new CartesianGeometryBlockLoader(
                        name(),
                        (BlockLoaderFunctionConfig.GeometryTransform) config,
                        blContext.warnings()
                    );
                    default -> throw new UnsupportedOperationException("unknown fusion config [" + config.function() + "]");
                };
            }
            if (blContext.fieldExtractPreference() == FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS) {
                return new CartesianBoundsBlockLoader(name(), docValueFormat());
            }
            if (blContext.fieldExtractPreference() == FieldExtractPreference.EXTRACT_SPATIAL_CENTROID) {
                return new CartesianCentroidBlockLoader(name(), docValueFormat());
            }
            if (blContext.fieldExtractPreference() == FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS_AND_CENTROID) {
                return new CartesianBoundsAndCentroidBlockLoader(name(), docValueFormat());
            }
            if (isColumnar && blContext.parentField(name()) == null) {
                // Columnar: read the geometry value (WKB) straight from the field-owned doc value. Multi fields are
                // excluded: they keep no doc value and load their value from the parent.
                return new GeometrySourceBlockLoader(GeometrySourceDocValuesField.fieldName(name()));
            }
            if (blContext.fieldExtractPreference() == FieldExtractPreference.DOC_VALUES
                && hasDocValues()
                && supportsGeometryDocValueReconstruction()) {
                return new CartesianGeometryBlockLoader(name());
            }

            // Multi fields don't have fallback synthetic source.
            if (isSyntheticSource && blContext.parentField(name()) == null) {
                return blockLoaderFromFallbackSyntheticSource(blContext);
            }

            return blockLoaderFromSource(blContext);
        }

        static class CartesianBoundsBlockLoader extends BoundsBlockLoader {
            protected CartesianBoundsBlockLoader(String fieldName, GeometryDocValueFormat format) {
                super(fieldName, format);
            }

            protected void writeExtent(BlockLoader.IntBuilder builder, Extent extent) {
                // For cartesian_shape we store 4 values as a multi-valued field, in the same order as the fields in the Rectangle class
                builder.beginPositionEntry();
                builder.appendInt(Math.min(extent.negLeft, extent.posLeft));
                builder.appendInt(Math.max(extent.negRight, extent.posRight));
                builder.appendInt(extent.top);
                builder.appendInt(extent.bottom);
                builder.endPositionEntry();
            }
        }

        static class CartesianCentroidBlockLoader extends CentroidBlockLoader {
            protected CartesianCentroidBlockLoader(String fieldName, GeometryDocValueFormat format) {
                super(fieldName, CoordinateEncoder.CARTESIAN, format);
            }
        }

        static class CartesianBoundsAndCentroidBlockLoader extends BoundsAndCentroidBlockLoader {
            protected CartesianBoundsAndCentroidBlockLoader(String fieldName, GeometryDocValueFormat format) {
                super(fieldName, CoordinateEncoder.CARTESIAN, format);
            }

            @Override
            protected void writeBounds(BlockLoader.DoubleBuilder builder, Extent extent) {
                // For cartesian_shape we store 4 bounds values: minX, maxX, maxY (top), minY (bottom)
                builder.appendDouble(Math.min(extent.negLeft, extent.posLeft));
                builder.appendDouble(Math.max(extent.negRight, extent.posRight));
                builder.appendDouble(extent.top);
                builder.appendDouble(extent.bottom);
            }
        }

        static class CartesianGeometryBlockLoader extends GeometryBlockLoader {
            CartesianGeometryBlockLoader(String fieldName) {
                super(fieldName, CoordinateEncoder.CARTESIAN);
            }

            CartesianGeometryBlockLoader(String fieldName, BlockLoaderFunctionConfig.GeometryTransform transform, Warnings warnings) {
                super(fieldName, CoordinateEncoder.CARTESIAN, transform, warnings);
            }
        }
    }

    private final CartesianShapeIndexer indexer;

    public ShapeFieldMapper(
        String simpleName,
        MappedFieldType mappedFieldType,
        BuilderParams builderParams,
        Parser<Geometry> parser,
        Builder builder
    ) {
        super(
            simpleName,
            mappedFieldType,
            builderParams,
            builder.ignoreMalformed.get(),
            builder.coerce.get(),
            builder.ignoreZValue.get(),
            builder.orientation.get(),
            parser
        );
        this.indexer = new CartesianShapeIndexer(mappedFieldType.name());
    }

    @Override
    protected void index(DocumentParserContext context, Geometry geometry) {
        // TODO: Make common with the index method GeoShapeWithDocValuesFieldMapper
        if (geometry == null) {
            return;
        }
        boolean indexed = fieldType().indexType().hasPoints();
        List<IndexableField> fields = indexer.indexShape(geometry);
        if (indexed) {
            context.doc().addAll(fields);
        }
        if (fieldType().hasDocValues()) {
            String name = fieldType().name();
            BinaryShapeDocValuesField docValuesField = (BinaryShapeDocValuesField) context.doc().getByKey(name);
            if (docValuesField == null) {
                docValuesField = new BinaryShapeDocValuesField(name, CoordinateEncoder.CARTESIAN, fieldType().docValueFormat());
                // added to the document only once a value has triangles, since an empty triangle tree cannot be encoded
                context.doc().onlyAddKey(name, docValuesField);
            }
            final boolean hadFields = docValuesField.hasFields();
            // empty geometries are kept for reconstruction, and add nothing to the triangle tree, extent or centroid
            docValuesField.add(fields, geometry);
            if (hadFields == false && docValuesField.hasFields()) {
                context.doc().add(docValuesField);
            }

            if (fieldType().isColumnar() && context.mappingLookup().isMultiField(name) == false) {
                // Columnar rebuilds _source from doc values, so keep the original geometries verbatim in this field-owned
                // doc value (the merged triangle tree above cannot recover them). Multi fields are excluded: they are not
                // in _source and load their value from the parent.
                final String sourceName = GeometrySourceDocValuesField.fieldName(name);
                GeometrySourceDocValuesField sourceField = (GeometrySourceDocValuesField) context.doc().getByKey(sourceName);
                if (sourceField == null) {
                    sourceField = new GeometrySourceDocValuesField(sourceName);
                    context.doc().addWithKey(sourceName, sourceField);
                }
                sourceField.add(geometry);
            }
        } else if (indexed && fields.isEmpty() == false) {
            context.addToFieldNames(fieldType().name());
        }
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        if (fieldType().isColumnar() && fieldType().hasDocValues()) {
            // Columnar keeps the source geometries in this field's own doc value, so rebuild _source from there.
            return new SyntheticSourceSupport.Native(
                () -> new CompositeSyntheticFieldLoader(
                    leafName(),
                    fullPath(),
                    new GeometrySourceSyntheticFieldLoaderLayer(GeometrySourceDocValuesField.fieldName(fullPath()))
                )
            );
        }
        return super.syntheticSourceSupport();
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    @Override
    public ShapeFieldType fieldType() {
        return (ShapeFieldType) super.fieldType();
    }

    public static class CartesianShapeDocValuesField extends AbstractScriptFieldFactory<CartesianShapeValues.CartesianShapeValue>
        implements
            Field<CartesianShapeValues.CartesianShapeValue>,
            DocValuesScriptFieldFactory,
            ScriptDocValues.GeometrySupplier<CartesianPoint, CartesianShapeValues.CartesianShapeValue> {

        private final CartesianShapeValues in;
        protected final String name;

        private CartesianShapeValues.CartesianShapeValue value;

        // maintain bwc by making bounding box and centroid available to CartesianShapeValues (ScriptDocValues)
        private final CartesianPoint centroid = new CartesianPoint();
        private final CartesianBoundingBox boundingBox = new CartesianBoundingBox(new CartesianPoint(), new CartesianPoint());
        private ScriptDocValues<CartesianShapeValues.CartesianShapeValue> cartesianShapeScriptValues;

        public CartesianShapeDocValuesField(CartesianShapeValues in, String name) {
            this.in = in;
            this.name = name;
        }

        @Override
        public void setNextDocId(int docId) throws IOException {
            if (in.advanceExact(docId)) {
                value = in.value();
                centroid.reset(value.getX(), value.getY());
                boundingBox.topLeft().reset(value.boundingBox().minX(), value.boundingBox().maxY());
                boundingBox.bottomRight().reset(value.boundingBox().maxX(), value.boundingBox().minY());
            } else {
                value = null;
            }
        }

        @Override
        public ScriptDocValues<CartesianShapeValues.CartesianShapeValue> toScriptDocValues() {
            if (cartesianShapeScriptValues == null) {
                cartesianShapeScriptValues = new AbstractAtomicCartesianShapeFieldData.CartesianShapeScriptValues(this);
            }

            return cartesianShapeScriptValues;
        }

        @Override
        public CartesianShapeValues.CartesianShapeValue getInternal(int index) {
            if (index != 0) {
                throw new UnsupportedOperationException();
            }

            return value;
        }

        // maintain bwc by making centroid available to CartesianShapeValues (ScriptDocValues)
        @Override
        public CartesianPoint getInternalCentroid() {
            return centroid;
        }

        // maintain bwc by making centroid available to CartesianShapeValues (ScriptDocValues)
        @Override
        public CartesianBoundingBox getInternalBoundingBox() {
            return boundingBox;
        }

        @Override
        public CartesianPoint getInternalLabelPosition() {
            try {
                return new CartesianPoint(value.labelPosition());
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to parse geo shape label position: " + e.getMessage(), e);
            }
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public boolean isEmpty() {
            return value == null;
        }

        @Override
        public int size() {
            return value == null ? 0 : 1;
        }

        public CartesianShapeValues.CartesianShapeValue get(CartesianShapeValues.CartesianShapeValue defaultValue) {
            return get(0, defaultValue);
        }

        public CartesianShapeValues.CartesianShapeValue get(int index, CartesianShapeValues.CartesianShapeValue defaultValue) {
            if (isEmpty() || index != 0) {
                return defaultValue;
            }

            return value;
        }

        @Override
        public Iterator<CartesianShapeValues.CartesianShapeValue> iterator() {
            return new Iterator<>() {
                private int index = 0;

                @Override
                public boolean hasNext() {
                    return index < size();
                }

                @Override
                public CartesianShapeValues.CartesianShapeValue next() {
                    if (hasNext() == false) {
                        throw new NoSuchElementException();
                    }
                    return value;
                }
            };
        }
    }
}
