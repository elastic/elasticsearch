/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.spatial.index.mapper;

import org.apache.lucene.document.LatLonShape;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.geo.LatLonGeometry;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.geo.GeoBoundingBox;
import org.elasticsearch.common.geo.GeoFormatterFactory;
import org.elasticsearch.common.geo.GeoPoint;
import org.elasticsearch.common.geo.GeometryFormatterFactory;
import org.elasticsearch.common.geo.GeometryParser;
import org.elasticsearch.common.geo.Orientation;
import org.elasticsearch.common.geo.ShapeRelation;
import org.elasticsearch.common.geo.SimpleVectorTileFormatter;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.utils.GeometryValidator;
import org.elasticsearch.geometry.utils.WellKnownBinary;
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
import org.elasticsearch.index.mapper.GeoShapeIndexer;
import org.elasticsearch.index.mapper.GeoShapeParser;
import org.elasticsearch.index.mapper.GeoShapeQueryable;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MappingParserContext;
import org.elasticsearch.index.mapper.OnScriptError;
import org.elasticsearch.index.mapper.StoredValueFetcher;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.Warnings;
import org.elasticsearch.index.mapper.blockloader.docvalues.fn.GeoGridFromShapeDocValuesBlockLoader;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.legacygeo.mapper.LegacyGeoShapeFieldMapper;
import org.elasticsearch.lucene.spatial.BinaryShapeDocValuesField;
import org.elasticsearch.lucene.spatial.CoordinateEncoder;
import org.elasticsearch.lucene.spatial.GeometryDocValueFormat;
import org.elasticsearch.lucene.spatial.GeometryDocValueReader;
import org.elasticsearch.lucene.spatial.LatLonShapeDocValuesQuery;
import org.elasticsearch.script.GeometryFieldScript;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptCompiler;
import org.elasticsearch.script.field.AbstractScriptFieldFactory;
import org.elasticsearch.script.field.DocValuesScriptFieldFactory;
import org.elasticsearch.script.field.Field;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.FieldValues;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.xpack.spatial.index.fielddata.GeoShapeValues;
import org.elasticsearch.xpack.spatial.index.fielddata.plain.AbstractAtomicGeoShapeShapeFieldData;
import org.elasticsearch.xpack.spatial.index.fielddata.plain.LatLonShapeIndexFieldData;
import org.elasticsearch.xpack.spatial.search.aggregations.support.GeoShapeValuesSourceType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Function;

/**
 * FieldMapper for indexing {@link LatLonShape}s.
 * <p>
 * Format supported:
 * <p>
 * "field" : {
 * "type" : "polygon",
 * "coordinates" : [
 * [ [100.0, 0.0], [101.0, 0.0], [101.0, 1.0], [100.0, 1.0], [100.0, 0.0] ]
 * ]
 * }
 * <p>
 * or:
 * <p>
 * "field" : "POLYGON ((100.0 0.0, 101.0 0.0, 101.0 1.0, 100.0 1.0, 100.0 0.0))
 */
public class GeoShapeWithDocValuesFieldMapper extends AbstractShapeGeometryFieldMapper<Geometry> {
    public static final String CONTENT_TYPE = "geo_shape";

    public static final class Builder extends FieldMapper.Builder {

        final Parameter<Boolean> indexed = Parameter.indexParam(true);
        final Parameter<Boolean> stored = Parameter.storeParam(false);
        final Parameter<Boolean> hasDocValues;

        final Parameter<Explicit<Boolean>> ignoreMalformed;
        final Parameter<Explicit<Boolean>> ignoreZValue = ignoreZValueParam();
        final Parameter<Explicit<Boolean>> coerce;
        final Parameter<Explicit<Orientation>> orientation = orientationParam();
        private final Parameter<Script> script = Parameter.scriptParam();
        private final Parameter<OnScriptError> onScriptErrorParam = Parameter.onScriptErrorParam(script);
        final Parameter<Map<String, String>> meta = Parameter.metaParam();
        private final ScriptCompiler scriptCompiler;
        private final IndexVersion version;
        private final GeoFormatterFactory<Geometry> geoFormatterFactory;

        public Builder(
            String name,
            IndexVersion version,
            ScriptCompiler scriptCompiler,
            boolean ignoreMalformedByDefault,
            boolean coerceByDefault,
            GeoFormatterFactory<Geometry> geoFormatterFactory
        ) {
            super(name);
            this.version = version;
            this.scriptCompiler = scriptCompiler;
            this.geoFormatterFactory = geoFormatterFactory;
            this.ignoreMalformed = ignoreMalformedParam(ignoreMalformedByDefault);
            this.coerce = coerceParam(coerceByDefault);
            this.hasDocValues = Parameter.docValuesParam(IndexVersions.V_7_8_0.onOrBefore(version));
            addScriptValidation(script, indexed, hasDocValues);
        }

        // for testing
        Builder setStored(boolean stored) {
            this.stored.setValue(stored);
            return this;
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] {
                indexed,
                hasDocValues,
                stored,
                ignoreMalformed,
                ignoreZValue,
                coerce,
                orientation,
                script,
                onScriptErrorParam,
                meta };
        }

        private FieldValues<Geometry> scriptValues() {
            if (this.script.get() == null) {
                return null;
            }
            GeometryFieldScript.Factory factory = scriptCompiler.compile(this.script.get(), GeometryFieldScript.CONTEXT);
            return factory == null
                ? null
                : (lookup, ctx, doc, consumer) -> factory.newFactory(leafName(), script.get().getParams(), lookup, OnScriptError.FAIL)
                    .newInstance(ctx)
                    .runForDoc(doc, consumer);
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        @Override
        protected void throwMergeTypeConflict(FieldMapper.Builder incoming, String fullName) {
            if (incoming instanceof LegacyGeoShapeFieldMapper.Builder) {
                throw new IllegalArgumentException(
                    "mapper [" + fullName + "] of type [geo_shape] cannot change strategy from [BKD] to [recursive]"
                );
            }
            super.throwMergeTypeConflict(incoming, fullName);
        }

        @Override
        public GeoShapeWithDocValuesFieldMapper build(MapperBuilderContext context) {
            if (multiFieldsBuilder.hasMultiFields()) {
                /*
                 * We have no plans to fail on multifields because it isn't worth breaking
                 * even the tiny fraction of users.
                 */
                DEPRECATION_LOGGER.warn(
                    DeprecationCategory.MAPPINGS,
                    "geo_shape_multifields",
                    "Adding multifields to [geo_shape] mappers has no effect"
                );
            }
            GeometryParser geometryParser = new GeometryParser(
                orientation.get().value().getAsBoolean(),
                coerce.get().value(),
                ignoreZValue.get().value()
            );
            GeoShapeParser parser = new GeoShapeParser(geometryParser, orientation.get().value());
            GeoShapeWithDocValuesFieldType ft = new GeoShapeWithDocValuesFieldType(
                context.buildFullName(leafName()),
                indexed.get(),
                hasDocValues.get(),
                stored.get(),
                orientation.get().value(),
                parser,
                scriptValues(),
                geoFormatterFactory,
                context.isSourceSynthetic(),
                context.isStrictColumnar(),
                version,
                meta.get()
            );
            hasScript = script.get() != null;
            onScriptError = onScriptErrorParam.get();
            return new GeoShapeWithDocValuesFieldMapper(
                leafName(),
                ft,
                builderParams(this, context),
                new GeoShapeIndexer(orientation.get().value(), ft.name()),
                parser,
                this
            );
        }
    }

    public static final class GeoShapeWithDocValuesFieldType extends AbstractShapeGeometryFieldType<Geometry> implements GeoShapeQueryable {

        /** Steps in degrees to which doc values quantize longitudes and latitudes. */
        private static final double DOC_VALUES_LON_STEP = 360d / (1L << 32);
        private static final double DOC_VALUES_LAT_STEP = 180d / (1L << 32);

        private final GeoFormatterFactory<Geometry> geoFormatterFactory;
        private final FieldValues<Geometry> scriptValues;
        private final boolean isSyntheticSource;
        private final boolean isColumnar;

        public GeoShapeWithDocValuesFieldType(
            String name,
            boolean indexed,
            boolean hasDocValues,
            boolean isStored,
            Orientation orientation,
            GeoShapeParser parser,
            FieldValues<Geometry> scriptValues,
            GeoFormatterFactory<Geometry> geoFormatterFactory,
            boolean isSyntheticSource,
            IndexVersion indexCreatedVersion,
            Map<String, String> meta
        ) {
            this(
                name,
                indexed,
                hasDocValues,
                isStored,
                orientation,
                parser,
                scriptValues,
                geoFormatterFactory,
                isSyntheticSource,
                false,
                indexCreatedVersion,
                meta
            );
        }

        public GeoShapeWithDocValuesFieldType(
            String name,
            boolean indexed,
            boolean hasDocValues,
            boolean isStored,
            Orientation orientation,
            GeoShapeParser parser,
            FieldValues<Geometry> scriptValues,
            GeoFormatterFactory<Geometry> geoFormatterFactory,
            boolean isSyntheticSource,
            boolean isColumnar,
            IndexVersion indexCreatedVersion,
            Map<String, String> meta
        ) {
            super(name, IndexType.points(indexed, hasDocValues), isStored, parser, orientation, indexCreatedVersion, meta);
            this.scriptValues = scriptValues;
            this.geoFormatterFactory = geoFormatterFactory;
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
            return (cache, breakerService) -> new LatLonShapeIndexFieldData(
                name(),
                docValueFormat(),
                GeoShapeValuesSourceType.instance(),
                GeoShapeDocValuesField::new
            );
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public Query geoShapeQuery(SearchExecutionContext context, String fieldName, ShapeRelation relation, LatLonGeometry... geometries) {
            failIfNotIndexedNorDocValuesFallback(context);
            // CONTAINS queries are not supported by VECTOR strategy for indices created before version 7.5.0 (Lucene 8.3.0)
            if (relation == ShapeRelation.CONTAINS && context.indexVersionCreated().before(IndexVersions.V_7_5_0)) {
                throw new QueryShardException(
                    context,
                    ShapeRelation.CONTAINS + " query relation not supported for Field [" + fieldName + "]."
                );
            }
            Query query;
            if (indexType.hasPoints()) {
                query = LatLonShape.newGeometryQuery(fieldName, relation.getLuceneRelation(), geometries);
                if (hasDocValues()) {
                    final Query queryDocValues = new LatLonShapeDocValuesQuery(
                        fieldName,
                        docValueFormat(),
                        relation.getLuceneRelation(),
                        geometries
                    );
                    query = new IndexOrDocValuesQuery(query, queryDocValues);
                }
            } else {
                query = new LatLonShapeDocValuesQuery(fieldName, docValueFormat(), relation.getLuceneRelation(), geometries);
            }
            return query;
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            if (isStored()) {
                Function<List<Geometry>, List<Object>> formatter = getFormatter(format != null ? format : GeometryFormatterFactory.GEOJSON);
                return new StoredValueFetcher(context.lookup(), name()) {
                    @Override
                    public List<Object> parseStoredValues(List<Object> storedValues) {
                        final List<Geometry> values = new ArrayList<>(storedValues.size());
                        for (Object storedValue : storedValues) {
                            if (storedValue instanceof BytesRef bytesRef) {
                                values.add(
                                    WellKnownBinary.fromWKB(GeometryValidator.NOOP, false, bytesRef.bytes, bytesRef.offset, bytesRef.length)
                                );
                            } else {
                                throw new IllegalArgumentException("Unexpected class fetching [" + name() + "]: " + storedValue.getClass());
                            }
                        }
                        return formatter.apply(values);
                    }
                };
            }
            if (scriptValues != null) {
                Function<List<Geometry>, List<Object>> formatter = getFormatter(format != null ? format : GeometryFormatterFactory.GEOJSON);
                return FieldValues.valueListFetcher(scriptValues, formatter, context);
            }
            if (format != null
                && hasDocValues()
                && supportsGeometryDocValueReconstruction()
                && format.startsWith(SimpleVectorTileFormatter.MVT)
                // Nested values are fetched with the doc id of the root document, which holds no doc values for the field
                && context.nestedLookup().getNestedParent(name()) == null
                // Without source the doc values are the only way to render the geometry, even if not at pixel precision
                && (context.isSourceEnabled() == false || docValuesHavePixelPrecision(format))) {
                // Vector tiles are rendered at pixel precision, so the quantized geometries in the doc values are good enough
                return docValuesValueFetcher(getFormatter(format));
            }
            return super.valueFetcher(context, format);
        }

        private static boolean docValuesHavePixelPrecision(String format) {
            final int start = format.indexOf('(');
            if (start == -1 || format.endsWith(")") == false) {
                // Let the source path report the invalid format
                return false;
            }
            return SimpleVectorTileFormatter.hasPixelPrecision(
                format.substring(start + 1, format.length() - 1),
                DOC_VALUES_LON_STEP,
                DOC_VALUES_LAT_STEP
            );
        }

        private ValueFetcher docValuesValueFetcher(Function<List<Geometry>, List<Object>> formatter) {
            return new ValueFetcher() {
                private final GeometryDocValueReader reader = new GeometryDocValueReader(docValueFormat());
                private BinaryDocValues values;

                @Override
                public void setNextReader(LeafReaderContext context) {
                    try {
                        values = DocValues.getBinary(context.reader(), name());
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }

                @Override
                public List<Object> fetchValues(Source source, int doc, List<Object> ignoredValues) throws IOException {
                    if (values.advanceExact(doc) == false) {
                        return List.of();
                    }
                    reader.reset(values.binaryValue());
                    final Geometry geometry = reader.getGeometry(CoordinateEncoder.GEO);
                    if (geometry == null) {
                        throw new IllegalStateException("Unable to reconstruct geometry from doc values for field [" + name() + "]");
                    }
                    try {
                        // geometries are already normalized
                        return formatter.apply(List.of(geometry));
                    } catch (IllegalArgumentException e) {
                        // Geometries that cannot be rendered, e.g. out of the Mercator range, produce no features. Unlike fetching
                        // from source they are not reported as ignored values, as there is no source value to report.
                        return List.of();
                    }
                }

                @Override
                public StoredFieldsSpec storedFieldsSpec() {
                    return StoredFieldsSpec.NO_REQUIREMENTS;
                }
            };
        }

        @Override
        protected Function<List<Geometry>, List<Object>> getFormatter(String format) {
            return geoFormatterFactory.getFormatter(format, Function.identity());
        }

        @Override
        public boolean supportsBlockLoaderConfig(BlockLoaderFunctionConfig config, FieldExtractPreference preference) {
            // Grid cells are computed from the indexed triangle tree in the doc values, whatever the extract preference asks for
            // the shape itself. Geometry transforms need doc values that can reconstruct the indexed geometry.
            if (hasDocValues() == false) {
                return false;
            }
            return config instanceof BlockLoaderFunctionConfig.GeoGrid
                || (config instanceof BlockLoaderFunctionConfig.GeometryTransform && supportsGeometryDocValueReconstruction());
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
                    case ST_GEOHASH, ST_GEOTILE, ST_GEOHEX -> new GeoGridFromShapeDocValuesBlockLoader(
                        name(),
                        docValueFormat(),
                        (BlockLoaderFunctionConfig.GeoGrid) config,
                        blContext.warnings()
                    );
                    case ST_SIMPLIFY, ST_SIMPLIFYPRESERVETOPOLOGY, ST_BUFFER -> new GeoGeometryBlockLoader(
                        name(),
                        (BlockLoaderFunctionConfig.GeometryTransform) config,
                        blContext.warnings()
                    );
                    default -> throw new UnsupportedOperationException("unknown fusion config [" + config.function() + "]");
                };
            }
            if (blContext.fieldExtractPreference() == FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS) {
                return new GeoBoundsBlockLoader(name(), docValueFormat());
            }
            if (blContext.fieldExtractPreference() == FieldExtractPreference.EXTRACT_SPATIAL_CENTROID) {
                return new GeoCentroidBlockLoader(name(), docValueFormat());
            }
            if (blContext.fieldExtractPreference() == FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS_AND_CENTROID) {
                return new GeoBoundsAndCentroidBlockLoader(name(), docValueFormat());
            }
            if (isColumnar && blContext.parentField(name()) == null) {
                // Columnar: read the geometry value (WKB) straight from the field-owned doc value. Multi fields are
                // excluded: they keep no doc value and load their value from the parent.
                return new GeometrySourceBlockLoader(GeometrySourceDocValuesField.fieldName(name()));
            }
            if (blContext.fieldExtractPreference() == FieldExtractPreference.DOC_VALUES
                && hasDocValues()
                && supportsGeometryDocValueReconstruction()) {
                return new GeoGeometryBlockLoader(name());
            }
            // Multi fields don't have fallback synthetic source.
            if (isSyntheticSource && blContext.parentField(name()) == null) {
                return blockLoaderFromFallbackSyntheticSource(blContext);
            }

            return blockLoaderFromSource(blContext);
        }

        static class GeoBoundsBlockLoader extends AbstractShapeGeometryFieldMapper.AbstractShapeGeometryFieldType.BoundsBlockLoader {

            GeoBoundsBlockLoader(String fieldName, GeometryDocValueFormat format) {
                super(fieldName, format);
            }
        }

        static class GeoCentroidBlockLoader extends AbstractShapeGeometryFieldMapper.AbstractShapeGeometryFieldType.CentroidBlockLoader {

            GeoCentroidBlockLoader(String fieldName, GeometryDocValueFormat format) {
                super(fieldName, CoordinateEncoder.GEO, format);
            }
        }

        static class GeoBoundsAndCentroidBlockLoader extends
            AbstractShapeGeometryFieldMapper.AbstractShapeGeometryFieldType.BoundsAndCentroidBlockLoader {

            GeoBoundsAndCentroidBlockLoader(String fieldName, GeometryDocValueFormat format) {
                super(fieldName, CoordinateEncoder.GEO, format);
            }
        }

        static class GeoGeometryBlockLoader extends AbstractShapeGeometryFieldMapper.AbstractShapeGeometryFieldType.GeometryBlockLoader {
            GeoGeometryBlockLoader(String fieldName) {
                super(fieldName, CoordinateEncoder.GEO);
            }

            GeoGeometryBlockLoader(String fieldName, BlockLoaderFunctionConfig.GeometryTransform transform, Warnings warnings) {
                super(fieldName, CoordinateEncoder.GEO, transform, warnings);
            }
        }
    }

    public static class TypeParser implements Mapper.TypeParser {

        private final GeoFormatterFactory<Geometry> geoFormatterFactory;

        public TypeParser(GeoFormatterFactory<Geometry> geoFormatterFactory) {
            this.geoFormatterFactory = geoFormatterFactory;
        }

        @Override
        @SuppressWarnings("deprecation")
        public Mapper.Builder parse(String name, Map<String, Object> node, MappingParserContext parserContext)
            throws MapperParsingException {
            FieldMapper.Builder builder;
            boolean ignoreMalformedByDefault = IGNORE_MALFORMED_SETTING.get(parserContext.getSettings());
            boolean coerceByDefault = COERCE_SETTING.get(parserContext.getSettings());
            if (LegacyGeoShapeFieldMapper.containsDeprecatedParameter(node.keySet())) {
                if (parserContext.indexVersionCreated().onOrAfter(IndexVersions.V_8_0_0)) {
                    Set<String> deprecatedParams = LegacyGeoShapeFieldMapper.getDeprecatedParameters(node.keySet());
                    throw new IllegalArgumentException(
                        "using deprecated parameters "
                            + Arrays.toString(deprecatedParams.toArray())
                            + " in mapper ["
                            + name
                            + "] of type [geo_shape] is no longer allowed"
                    );
                }
                builder = new LegacyGeoShapeFieldMapper.Builder(
                    name,
                    parserContext.indexVersionCreated(),
                    ignoreMalformedByDefault,
                    coerceByDefault
                );
            } else {
                builder = new GeoShapeWithDocValuesFieldMapper.Builder(
                    name,
                    parserContext.indexVersionCreated(),
                    parserContext.scriptCompiler(),
                    ignoreMalformedByDefault,
                    coerceByDefault,
                    geoFormatterFactory
                );
            }
            builder.parse(name, parserContext, node);
            return builder;
        }
    }

    private final GeoShapeIndexer indexer;
    private final boolean indexed;

    public GeoShapeWithDocValuesFieldMapper(
        String simpleName,
        MappedFieldType mappedFieldType,
        BuilderParams builderParams,
        GeoShapeIndexer indexer,
        GeoShapeParser parser,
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
        this.indexer = indexer;
        this.indexed = mappedFieldType.indexType().hasPoints();
    }

    @Override
    protected void index(DocumentParserContext context, Geometry geometry) {
        // TODO: Make common with the index method ShapeFieldMapper
        if (geometry == null) {
            return;
        }
        final Geometry normalizedGeometry = indexer.normalize(geometry);
        final List<IndexableField> fields = indexer.getIndexableFields(normalizedGeometry);
        if (indexed) {
            context.doc().addAll(fields);
        }
        if (fieldType().hasDocValues()) {
            final String name = fieldType().name();
            BinaryShapeDocValuesField docValuesField = (BinaryShapeDocValuesField) context.doc().getByKey(name);
            if (docValuesField == null) {
                docValuesField = new BinaryShapeDocValuesField(name, CoordinateEncoder.GEO, fieldType().docValueFormat());
                // added to the document only once a value has triangles, since an empty triangle tree cannot be encoded
                context.doc().onlyAddKey(name, docValuesField);
            }
            final boolean hadFields = docValuesField.hasFields();
            // the original geometry gives the precise centroid, and the normalized geometry is persisted for reconstruction,
            // including empty geometries, which add nothing to the triangle tree, extent or centroid
            docValuesField.add(fields, geometry, normalizedGeometry);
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
                // Store the normalized geometry: that is what is indexed and what the value/_source reflect.
                sourceField.add(normalizedGeometry);
            }
        } else if (indexed && fields.isEmpty() == false) {
            context.addToFieldNames(fieldType().name());
        }

        if (fieldType().isStored()) {
            context.doc().add(new StoredField(fieldType().name(), WellKnownBinary.toWKB(normalizedGeometry, ByteOrder.LITTLE_ENDIAN)));
        }
    }

    @Override
    protected void indexScriptValues(
        SearchLookup searchLookup,
        LeafReaderContext readerContext,
        int doc,
        DocumentParserContext documentParserContext
    ) {
        fieldType().scriptValues.valuesForDoc(searchLookup, readerContext, doc, geometry -> index(documentParserContext, geometry));
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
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
    public GeoShapeWithDocValuesFieldType fieldType() {
        return (GeoShapeWithDocValuesFieldType) super.fieldType();
    }

    public static class GeoShapeDocValuesField extends AbstractScriptFieldFactory<GeoShapeValues.GeoShapeValue>
        implements
            Field<GeoShapeValues.GeoShapeValue>,
            DocValuesScriptFieldFactory,
            ScriptDocValues.GeometrySupplier<GeoPoint, GeoShapeValues.GeoShapeValue> {

        private final GeoShapeValues in;
        protected final String name;

        private GeoShapeValues.GeoShapeValue value;

        // maintain bwc by making bounding box and centroid available to GeoShapeValues (ScriptDocValues)
        private final GeoPoint centroid = new GeoPoint();
        private final GeoBoundingBox boundingBox = new GeoBoundingBox(new GeoPoint(), new GeoPoint());
        private ScriptDocValues<GeoShapeValues.GeoShapeValue> geoShapeScriptValues;

        public GeoShapeDocValuesField(GeoShapeValues in, String name) {
            this.in = in;
            this.name = name;
        }

        @Override
        public void setNextDocId(int docId) throws IOException {
            if (in.advanceExact(docId)) {
                value = in.value();
                centroid.reset(value.getY(), value.getX());
                boundingBox.topLeft().reset(value.boundingBox().maxY(), value.boundingBox().minX());
                boundingBox.bottomRight().reset(value.boundingBox().minY(), value.boundingBox().maxX());
            } else {
                value = null;
            }
        }

        @Override
        public ScriptDocValues<GeoShapeValues.GeoShapeValue> toScriptDocValues() {
            if (geoShapeScriptValues == null) {
                geoShapeScriptValues = new AbstractAtomicGeoShapeShapeFieldData.GeoShapeScriptValues(this);
            }

            return geoShapeScriptValues;
        }

        @Override
        public GeoShapeValues.GeoShapeValue getInternal(int index) {
            if (index != 0) {
                throw new UnsupportedOperationException();
            }

            return value;
        }

        // maintain bwc by making centroid available to GeoShapeValues (ScriptDocValues)
        @Override
        public GeoPoint getInternalCentroid() {
            return centroid;
        }

        // maintain bwc by making centroid available to GeoShapeValues (ScriptDocValues)
        @Override
        public GeoBoundingBox getInternalBoundingBox() {
            return boundingBox;
        }

        @Override
        public GeoPoint getInternalLabelPosition() {
            try {
                return new GeoPoint(value.labelPosition());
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

        public GeoShapeValues.GeoShapeValue get(GeoShapeValues.GeoShapeValue defaultValue) {
            return get(0, defaultValue);
        }

        public GeoShapeValues.GeoShapeValue get(int index, GeoShapeValues.GeoShapeValue defaultValue) {
            if (isEmpty() || index != 0) {
                return defaultValue;
            }

            return value;
        }

        @Override
        public Iterator<GeoShapeValues.GeoShapeValue> iterator() {
            return new Iterator<>() {
                private int index = 0;

                @Override
                public boolean hasNext() {
                    return index < size();
                }

                @Override
                public GeoShapeValues.GeoShapeValue next() {
                    if (hasNext() == false) {
                        throw new NoSuchElementException();
                    }
                    return value;
                }
            };
        }
    }
}
