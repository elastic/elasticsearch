/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermRangeQuery;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.ColumnarOffsetsBuilder;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfColumnTransforms;
import org.elasticsearch.escf.LuceneBinaryColumn;
import org.elasticsearch.escf.LuceneLongColumn;
import org.elasticsearch.escf.PresentDocIterator;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexNumericFieldData.NumericType;
import org.elasticsearch.index.fielddata.SourceValueFetcherSortedBooleanIndexFieldData;
import org.elasticsearch.index.fielddata.plain.SortedNumericIndexFieldData;
import org.elasticsearch.index.mapper.blockloader.docvalues.BooleansBlockLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.script.BooleanFieldScript;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptCompiler;
import org.elasticsearch.script.field.BooleanDocValuesField;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.search.lookup.FieldValues;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.elasticsearch.core.Strings.truncateForError;
import static org.elasticsearch.index.mapper.FieldArrayContext.getOffsetsFieldName;
import static org.elasticsearch.index.mapper.FieldMapper.Parameter.useTimeSeriesDocValuesSkippers;

/**
 * A field mapper for boolean fields.
 */
public class BooleanFieldMapper extends FieldMapper {

    public static final String CONTENT_TYPE = "boolean";

    public static class Values {
        public static final BytesRef TRUE = new BytesRef("T");
        public static final BytesRef FALSE = new BytesRef("F");
    }

    private static final IndexableFieldType SORTED_NUMERIC_DV_FIELD_TYPE = SortedNumericDocValuesField.TYPE;
    private static final IndexableFieldType SORTED_NUMERIC_DV_INDEXED_FIELD_TYPE = SortedNumericDocValuesField.indexedField("_sentinel", 0L)
        .fieldType();
    private static final IndexableFieldType BOOL_STORED_FIELD_TYPE = new StoredField("_sentinel", "").fieldType();

    private static BooleanFieldMapper toType(FieldMapper in) {
        return (BooleanFieldMapper) in;
    }

    public static final class Builder extends FieldMapper.DimensionBuilder {

        private final DocValuesParameter docValuesParameters;
        private final Parameter<Boolean> indexed;
        private final Parameter<Boolean> stored = Parameter.storeParam(false);
        private final Parameter<Explicit<Boolean>> ignoreMalformed;
        private final Parameter<Boolean> nullValue = new Parameter<>(
            "null_value",
            false,
            () -> null,
            (n, c, o) -> o == null ? null : XContentMapValues.nodeBooleanValue(o),
            XContentBuilder::field,
            Objects::toString
        ).acceptsNull();

        private final Parameter<Script> script = Parameter.scriptParam();
        private final Parameter<OnScriptError> onScriptErrorParam = Parameter.onScriptErrorParam(script);

        private final Parameter<Map<String, String>> meta = Parameter.metaParam();

        private final ScriptCompiler scriptCompiler;

        private final IndexSettings indexSettings;

        private final Parameter<Boolean> dimension;

        public Builder(String name, ScriptCompiler scriptCompiler, IndexSettings indexSettings) {
            super(name);
            this.scriptCompiler = Objects.requireNonNull(scriptCompiler);
            this.indexSettings = Objects.requireNonNull(indexSettings);
            this.docValuesParameters = DocValuesParameter.of(
                DocValuesParameter.defaultValues(
                    indexSettings,
                    DocValuesParameter.Values.ENABLED_LOW_CARDINALITY,
                    DocValuesParameter.Values.Cardinality.LOW
                ),
                indexSettings
            );
            this.ignoreMalformed = Parameter.explicitBoolParam(
                "ignore_malformed",
                true,
                IGNORE_MALFORMED_SETTING.get(indexSettings.getSettings())
            );
            this.script.precludesParameters(ignoreMalformed, nullValue);
            this.dimension = TimeSeriesParams.dimensionParam(() -> docValuesParameters.get().enabled());
            this.indexed = Parameter.indexParam(indexSettings, dimension);
            addScriptValidation(script, indexed, () -> docValuesParameters.getValue().enabled());
        }

        public Builder dimension(boolean dimension) {
            this.dimension.setValue(dimension);
            return this;
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] {
                meta,
                docValuesParameters,
                docValuesParameters.multiValue(),
                docValuesParameters.nullability(),
                docValuesParameters.onFailure(),
                indexed,
                nullValue,
                stored,
                script,
                onScriptErrorParam,
                ignoreMalformed,
                dimension };
        }

        private IndexType indexType() {
            if (indexed.get() && indexSettings.getIndexVersionCreated().isLegacyIndexVersion() == false) {
                return IndexType.terms(true, docValuesParameters.getValue().enabled());
            }
            if (docValuesParameters.get().enabled() == false) {
                return IndexType.NONE;
            }
            if (indexSettings.useDocValuesSkipper()
                && indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.STANDARD_INDEXES_USE_SKIPPERS)) {
                return IndexType.skippers();
            }
            return useTimeSeriesDocValuesSkippers(indexSettings, dimension.get()) ? IndexType.skippers() : IndexType.docValuesOnly();
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        @Override
        public BooleanFieldMapper build(MapperBuilderContext context) {
            if (inheritDimensionParameterFromParentObject(context)) {
                dimension(true);
            }
            String offsetsFieldName = getOffsetsFieldName(
                context,
                indexSettings.sourceKeepMode(),
                docValuesParameters.getValue().enabled(),
                stored.getValue(),
                this,
                indexSettings.getIndexVersionCreated(),
                IndexVersions.SYNTHETIC_SOURCE_STORE_ARRAYS_NATIVELY_BOOLEAN,
                indexSettings.getMode().isStrictColumnar(),
                docValuesParameters.getValue().multiValue()
            );
            boolean readInArrayOrder = offsetsFieldName != null
                && docValuesParameters.getValue().multiValue()
                && indexSettings.getMode().isStrictColumnar();
            MappedFieldType ft = new BooleanFieldType(
                context.buildFullName(leafName()),
                indexType(),
                stored.getValue(),
                nullValue.getValue(),
                scriptValues(),
                meta.getValue(),
                dimension.getValue(),
                context.isSourceSynthetic(),
                readInArrayOrder,
                script.get() == null && docValuesParameters.getValue().multiValue() == false
            );
            hasScript = script.get() != null;
            onScriptError = onScriptErrorParam.getValue();
            return new BooleanFieldMapper(
                leafName(),
                ft,
                builderParams(this, context),
                context.isSourceSynthetic(),
                this,
                offsetsFieldName
            );
        }

        private FieldValues<Boolean> scriptValues() {
            if (script.get() == null) {
                return null;
            }
            BooleanFieldScript.Factory scriptFactory = scriptCompiler.compile(script.get(), BooleanFieldScript.CONTEXT);
            return scriptFactory == null
                ? null
                : (lookup, ctx, doc, consumer) -> scriptFactory.newFactory(leafName(), script.get().getParams(), lookup, OnScriptError.FAIL)
                    .newInstance(ctx)
                    .runForDoc(doc, consumer);
        }
    }

    public static final TypeParser PARSER = createTypeParserWithLegacySupport(
        (n, c) -> new Builder(n, c.scriptCompiler(), c.getIndexSettings())
    );

    private static final CheckedBiConsumer<XContentBuilder, Comparable<?>, IOException> OFFSETS_FALLBACK = (b, v) -> b.value((Boolean) v);

    public static final class BooleanFieldType extends TermBasedFieldType {

        private final Boolean nullValue;
        private final FieldValues<Boolean> scriptValues;
        private final boolean isDimension;
        private final boolean isSyntheticSource;
        private final boolean readInArrayOrder;
        private final boolean staticallySingleValued;

        public BooleanFieldType(
            String name,
            IndexType indexType,
            boolean isStored,
            Boolean nullValue,
            FieldValues<Boolean> scriptValues,
            Map<String, String> meta,
            boolean isDimension,
            boolean isSyntheticSource
        ) {
            this(name, indexType, isStored, nullValue, scriptValues, meta, isDimension, isSyntheticSource, false, false);
        }

        public BooleanFieldType(
            String name,
            IndexType indexType,
            boolean isStored,
            Boolean nullValue,
            FieldValues<Boolean> scriptValues,
            Map<String, String> meta,
            boolean isDimension,
            boolean isSyntheticSource,
            boolean readInArrayOrder,
            boolean staticallySingleValued
        ) {
            super(name, indexType, isStored, TextSearchInfo.SIMPLE_MATCH_ONLY, meta);
            this.nullValue = nullValue;
            this.scriptValues = scriptValues;
            this.isDimension = isDimension;
            this.isSyntheticSource = isSyntheticSource;
            this.readInArrayOrder = readInArrayOrder;
            this.staticallySingleValued = staticallySingleValued;
        }

        @Override
        public boolean isStaticallySingleValued() {
            return staticallySingleValued;
        }

        public BooleanFieldType(String name) {
            this(name, IndexType.terms(true, true));
        }

        public BooleanFieldType(String name, IndexType indexType) {
            this(name, indexType, true, false, null, Collections.emptyMap(), false, false);
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public boolean isSearchable() {
            return indexType.hasTerms() || hasDocValues();
        }

        @Override
        public boolean isDimension() {
            return isDimension;
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            if (format != null) {
                throw new IllegalArgumentException("Field [" + name() + "] of type [" + typeName() + "] doesn't support formats.");
            }
            if (this.scriptValues != null) {
                return FieldValues.valueFetcher(this.scriptValues, context);
            }
            return sourceValueFetcher(
                context.isSourceEnabled() ? context.sourcePath(name()) : Collections.emptySet(),
                context.getIndexSettings()
            );
        }

        private SourceValueFetcher sourceValueFetcher(Set<String> sourcePaths, IndexSettings indexSettings) {
            return new SourceValueFetcher(sourcePaths, nullValue, indexSettings.getIgnoredSourceFormat()) {
                @Override
                protected Boolean parseSourceValue(Object value) {
                    if (value instanceof Boolean) {
                        return (Boolean) value;
                    } else {
                        String textValue = value.toString();
                        return Booleans.parseBoolean(textValue, false);
                    }
                }
            };
        }

        @Override
        public BytesRef indexedValueForSearch(Object value) {
            if (value == null) {
                return Values.FALSE;
            }
            if (value instanceof Boolean) {
                return ((Boolean) value) ? Values.TRUE : Values.FALSE;
            }
            String sValue;
            if (value instanceof BytesRef) {
                sValue = ((BytesRef) value).utf8ToString();
            } else {
                sValue = value.toString();
            }
            return switch (sValue) {
                case "true" -> Values.TRUE;
                case "false" -> Values.FALSE;
                default -> throw new IllegalArgumentException(
                    "Can't parse boolean value [" + truncateForError(sValue) + "], expected [true] or [false]"
                );
            };
        }

        private long docValueForSearch(Object value) {
            BytesRef ref = indexedValueForSearch(value);
            if (Values.TRUE.equals(ref)) {
                return 1;
            } else {
                return 0;
            }
        }

        @Override
        public Boolean valueForDisplay(Object value) {
            if (value == null) {
                return null;
            }
            return switch (value.toString()) {
                case "F" -> false;
                case "T" -> true;
                default -> throw new IllegalArgumentException("Expected [T] or [F] but got [" + value + "]");
            };
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            if (hasDocValues()) {
                return new BooleansBlockLoader(name(), readInArrayOrder);
            }

            // columnar_stored pre-builds _source as a single blob; skip the per-field fallback loader.
            // Multi fields don't have fallback synthetic source.
            if (isSyntheticSource && blContext.mappingLookup().isSourceColumnarStored() == false && blContext.parentField(name()) == null) {
                return new FallbackSyntheticSourceBlockLoader(
                    fallbackSyntheticSourceBlockLoaderReader(),
                    name(),
                    IgnoredSourceFieldMapper.ignoredSourceFormat(blContext.indexSettings())
                ) {
                    @Override
                    public Builder builder(BlockFactory factory, int expectedCount) {
                        return factory.booleans(expectedCount);
                    }
                };
            }

            var fetcher = sourceValueFetcher(blContext.sourcePaths(name()), blContext.indexSettings());
            BlockSourceReader.LeafIteratorLookup lookup = indexType.hasTerms() || isStored()
                ? BlockSourceReader.lookupFromFieldNames(blContext.fieldNames(), name())
                : BlockSourceReader.lookupMatchingAll();
            return new BlockSourceReader.BooleansBlockLoader(fetcher, lookup);
        }

        private FallbackSyntheticSourceBlockLoader.Reader<?> fallbackSyntheticSourceBlockLoaderReader() {
            return new FallbackSyntheticSourceBlockLoader.SingleValueReader<Boolean>(nullValue) {
                @Override
                public void convertValue(Object value, List<Boolean> accumulator) {
                    try {
                        if (value instanceof Boolean b) {
                            accumulator.add(b);
                        } else {
                            String stringValue = value.toString();
                            // Matches logic in parser invoked by `parseCreateField`
                            accumulator.add(Booleans.parseBoolean(stringValue, false));
                        }
                    } catch (Exception e) {
                        // Malformed value, skip it
                    }
                }

                @Override
                protected void parseNonNullValue(XContentParser parser, List<Boolean> accumulator) {
                    // Aligned with implementation of `parseCreateField(XContentParser)`
                    try {
                        var value = parser.booleanValue();
                        accumulator.add(value);
                    } catch (Exception e) {
                        // Malformed value, skip it
                    }
                }

                @Override
                public void writeToBlock(List<Boolean> values, BlockLoader.Builder blockBuilder) {
                    var booleanBuilder = (BlockLoader.BooleanBuilder) blockBuilder;

                    for (var value : values) {
                        booleanBuilder.appendBoolean(value);
                    }
                }
            };
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            FielddataOperation operation = fieldDataContext.fielddataOperation();

            if (operation == FielddataOperation.SEARCH) {
                failIfNoDocValues();
            }

            if ((operation == FielddataOperation.SEARCH || operation == FielddataOperation.SCRIPT) && hasDocValues()) {
                return new SortedNumericIndexFieldData.Builder(name(), NumericType.BOOLEAN, BooleanDocValuesField::new, indexType);
            }

            if (operation == FielddataOperation.SCRIPT) {
                SearchLookup searchLookup = fieldDataContext.lookupSupplier().get();
                Set<String> sourcePaths = fieldDataContext.sourcePathsLookup().apply(name());

                return new SourceValueFetcherSortedBooleanIndexFieldData.Builder(
                    name(),
                    CoreValuesSourceType.BOOLEAN,
                    sourceValueFetcher(sourcePaths, fieldDataContext.indexSettings()),
                    searchLookup,
                    BooleanDocValuesField::new
                );
            }

            throw new IllegalStateException("unknown field data type [" + operation.name() + "]");
        }

        @Override
        public DocValueFormat docValueFormat(@Nullable String format, ZoneId timeZone) {
            checkNoFormat(format);
            checkNoTimeZone(timeZone);
            return DocValueFormat.BOOLEAN;
        }

        @Override
        public Query termQuery(Object value, SearchExecutionContext context) {
            failIfNotIndexedNorDocValuesFallback(context);
            if (indexType.hasTerms()) {
                return super.termQuery(value, context);
            } else {
                return SortedNumericDocValuesField.newSlowExactQuery(name(), docValueForSearch(value));
            }
        }

        @Override
        public Query termsQuery(Collection<?> values, SearchExecutionContext context) {
            failIfNotIndexedNorDocValuesFallback(context);
            if (indexType.hasTerms()) {
                return super.termsQuery(values, context);
            } else {
                Set<?> dedupe = new HashSet<>(values);
                BooleanQuery.Builder builder = new BooleanQuery.Builder();
                for (Object value : dedupe) {
                    builder.add(termQuery(value, context), BooleanClause.Occur.SHOULD);
                }
                return new ConstantScoreQuery(builder.build());
            }
        }

        @Override
        public Query rangeQuery(
            Object lowerTerm,
            Object upperTerm,
            boolean includeLower,
            boolean includeUpper,
            SearchExecutionContext context
        ) {
            failIfNotIndexedNorDocValuesFallback(context);
            if (indexType.hasTerms()) {
                return new TermRangeQuery(
                    name(),
                    lowerTerm == null ? null : indexedValueForSearch(lowerTerm),
                    upperTerm == null ? null : indexedValueForSearch(upperTerm),
                    includeLower,
                    includeUpper
                );
            } else {
                long l = 0;
                long u = 1;
                if (lowerTerm != null) {
                    l = docValueForSearch(lowerTerm);
                    if (includeLower == false) {
                        l = Math.max(1, l + 1);
                    }
                }
                if (upperTerm != null) {
                    u = docValueForSearch(upperTerm);
                    if (includeUpper == false) {
                        l = Math.min(0, l - 1);
                    }
                }
                if (l > u) {
                    return Queries.NO_DOCS_INSTANCE;
                }
                return SortedNumericDocValuesField.newSlowRangeQuery(name(), l, u);
            }
        }
    }

    private final Boolean nullValue;
    private final boolean indexed;
    private final DocValuesParameter.Values docValuesParameters;
    private final DocValuesFieldFactory dvFactory;
    private final boolean stored;
    private final FieldValues<Boolean> scriptValues;
    private final Explicit<Boolean> ignoreMalformed;
    private final IndexSettings indexSettings;
    private final boolean writeDimensionRouting;
    private final boolean storeMalformedFields;

    private final String offsetsFieldName;

    protected BooleanFieldMapper(
        String simpleName,
        MappedFieldType mappedFieldType,
        BuilderParams builderParams,
        boolean storeMalformedFields,
        Builder builder,
        String offsetsFieldName
    ) {
        super(simpleName, mappedFieldType, builderParams);
        this.nullValue = builder.nullValue.getValue();
        this.stored = builder.stored.getValue();
        this.indexed = builder.indexed.getValue();
        this.docValuesParameters = builder.docValuesParameters.getValue();
        this.dvFactory = new DocValuesFieldFactory(
            docValuesParameters.multiValue(),
            mappedFieldType.indexType.hasDocValuesSkipper(),
            builder.indexSettings.getIndexVersionCreated()
        );
        this.scriptValues = builder.scriptValues();
        this.indexSettings = builder.indexSettings;
        this.writeDimensionRouting = builder.dimension.getValue()
            && builder.indexSettings.getIndexRouting() instanceof IndexRouting.ExtractFromSource efs
            && efs.extractDimensionsWhileMapping();
        this.ignoreMalformed = builder.ignoreMalformed.getValue();
        this.storeMalformedFields = storeMalformedFields;
        this.offsetsFieldName = offsetsFieldName;
    }

    @Override
    public Map<String, NamedAnalyzer> indexAnalyzers() {
        return Map.of(mappedFieldType.name(), Lucene.KEYWORD_ANALYZER);
    }

    public DocValuesParameter.Values docValuesParameters() {
        return docValuesParameters;
    }

    @Override
    protected boolean shouldEnforceSingleValue(XContentParser.Token token) {
        return docValuesParameters.multiValue() == false && (token != XContentParser.Token.VALUE_NULL || nullValue != null);
    }

    @Override
    protected DocValuesParameter.Values.OnFailure onFailureBehavior() {
        return docValuesParameters.onFailure();
    }

    @Override
    public boolean isNullable() {
        return docValuesParameters.nullability() || nullValue != null;
    }

    @Override
    public BooleanFieldType fieldType() {
        return (BooleanFieldType) super.fieldType();
    }

    @Override
    public String getOffsetFieldName() {
        return offsetsFieldName;
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        if (indexed == false && stored == false && docValuesParameters.enabled() == false) {
            return;
        }

        Boolean value = null;
        XContentParser.Token token = context.parser().currentToken();
        if (token == XContentParser.Token.VALUE_NULL) {
            if (nullValue != null) {
                value = nullValue;
            }
        } else {
            try {
                value = context.parser().booleanValue();
            } catch (IllegalArgumentException e) {
                if (ignoreMalformed.value() && context.parser().currentToken().isValue()) {
                    context.addIgnoredField(mappedFieldType.name());
                    if (storeMalformedFields) {
                        // Save a copy of the field so synthetic source can load it
                        FallbackPostMapper.captureMalformed(context, fullPath(), offsetsFieldName, docValuesParameters.multiValue());
                    }
                    return;
                } else {
                    throw e;
                }
            }
        }
        indexValue(context, value);
        if (FieldArrayContext.shouldRecordOffsets(context, offsetsFieldName, docValuesParameters.multiValue())) {
            if (value != null) {
                context.getOffSetContext().recordOffset(offsetsFieldName, value, OFFSETS_FALLBACK);
            } else {
                context.getOffSetContext().recordNull(context, offsetsFieldName, OFFSETS_FALLBACK);
            }
        }
    }

    private void indexValue(DocumentParserContext context, Boolean value) {
        if (value == null) {
            return;
        }

        if (writeDimensionRouting) {
            context.getRoutingFields().addBoolean(fieldType().name(), value);
        }
        if (indexed) {
            context.doc().add(new StringField(fieldType().name(), value ? Values.TRUE : Values.FALSE, Field.Store.NO));
        }
        if (stored) {
            context.doc().add(new StoredField(fieldType().name(), value ? "T" : "F"));
        }
        if (docValuesParameters.enabled()) {
            dvFactory.addNumericField(context.doc(), fieldType().name(), value ? 1 : 0);
        } else {
            context.addToFieldNames(fieldType().name());
        }
    }

    @Override
    protected void indexScriptValues(
        SearchLookup searchLookup,
        LeafReaderContext readerContext,
        int doc,
        DocumentParserContext documentParserContext
    ) {
        this.scriptValues.valuesForDoc(searchLookup, readerContext, doc, value -> indexValue(documentParserContext, value));
    }

    @Override
    public void doValidate(MappingLookup lookup) {
        if (fieldType().isDimension() && null != lookup.nestedLookup().getNestedParent(fullPath())) {
            throw new IllegalArgumentException(
                TimeSeriesParams.TIME_SERIES_DIMENSION_PARAM + " can't be configured in nested field [" + fullPath() + "]"
            );
        }
    }

    @Override
    public boolean ignoreMalformed() {
        return ignoreMalformed.value();
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    private SourceLoader.SyntheticFieldLoader docValuesSyntheticFieldLoader() {
        if (offsetsFieldName != null) {
            var layers = new ArrayList<CompositeSyntheticFieldLoader.Layer>(2);
            layers.add(
                new SortedNumericWithOffsetsDocValuesSyntheticFieldLoaderLayer(
                    fullPath(),
                    offsetsFieldName,
                    (b, value) -> b.value(value == 1)
                )
            );
            CompositeSyntheticFieldLoader.addFallbackLayers(layers, this, indexSettings);
            return new CompositeSyntheticFieldLoader(leafName(), fullPath(), layers);
        } else {
            var layers = new ArrayList<CompositeSyntheticFieldLoader.Layer>(2);
            layers.add(new SortedNumericDocValuesSyntheticFieldLoaderLayer(fullPath(), (b, value) -> b.value(value == 1)));
            CompositeSyntheticFieldLoader.addFallbackLayers(layers, this, indexSettings);
            return new CompositeSyntheticFieldLoader(leafName(), fullPath(), layers);
        }
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        if (docValuesParameters.enabled()) {
            return new SyntheticSourceSupport.Native(this::docValuesSyntheticFieldLoader);
        }

        return super.syntheticSourceSupport();
    }

    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        return docValuesParameters.enabled() && dimensionAllowsColumnarParse(fieldType(), writeDimensionRouting);
    }

    /** A {@code null} element is a value only when {@code null_value} replaces it. */
    @Override
    protected boolean nullCountsAsValueBatch() {
        return nullValue != null;
    }

    @Override
    protected boolean doSupportsColumnarScript(IndexSettings indexSettings) {
        return doSupportsColumnarParse(indexSettings, Set.of());
    }

    @Override
    protected FieldValues<?> indexTimeScriptValues() {
        return scriptValues;
    }

    @Override
    protected boolean shouldEnforceSingleValueBatch() {
        return docValuesParameters.multiValue() == false;
    }

    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        doMapColumnBatch(ctx, source, ColumnOrigin.SOURCE);
    }

    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source, ColumnOrigin origin) {
        switch (source.kind()) {
            case EscfColumnKind.BOOL, EscfColumnKind.STRING, EscfColumnKind.ARRAY, EscfColumnKind.UNION, EscfColumnKind.LONG,
                EscfColumnKind.DOUBLE -> {
            } // handled below
            default -> throw new UnsupportedOperationException(
                Strings.format(
                    "mapColumnBatch: ESCF column kind [%s] is not yet supported for boolean field [%s]",
                    EscfColumnKind.name(source.kind()),
                    fullPath()
                )
            );
        }
        // Outside strict columnar the row path may keep array source as-is, either as offsets (even for a one-element array) or in
        // _ignored_source when this field has no offsets, and the batch path writes neither. Boolean arrays arrive as UNION, so the
        // generic ARRAY-only check in mapColumnBatch misses them.
        if (origin == ColumnOrigin.SOURCE
            && indexSettings.getMode().isStrictColumnar() == false
            && FallbackPostMapper.mayKeepArraySource(
                syntheticSourceMode() == SyntheticSourceMode.FALLBACK,
                FallbackPostMapper.effectiveKeepMode(sourceKeepMode(), indexSettings)
            )
            && holdsArray(source)) {
            throw new UnsupportedOperationException(
                "mapColumnBatch: boolean field [" + fullPath() + "] may keep array source outside a strict-columnar index mode"
            );
        }
        final EscfColumnData outData;
        try (BatchMalformedValues malformed = ctx.malformedValues(this, storeMalformedFields)) {
            outData = booleansToLongs(source, ctx.recycler(), malformed);
            // Register ownership before building the columns so that the buffers are released even if a later step throws.
            ctx.addResource(outData);
            malformed.emit();
        }
        if (fieldType().indexType().hasDocValuesSkipper()) {
            ctx.addColumn(
                LuceneLongColumn.of(outData, fieldType().name(), SORTED_NUMERIC_DV_INDEXED_FIELD_TYPE, LongColumn.NumericKind.INT)
            );
        } else {
            ctx.addColumn(LuceneLongColumn.of(outData, fieldType().name(), SORTED_NUMERIC_DV_FIELD_TYPE, LongColumn.NumericKind.INT));
        }
        if (indexed || stored) {
            EscfColumnData termsData = booleansToTerms(outData, ctx.recycler());
            ctx.addResource(termsData);
            if (indexed) {
                ctx.addColumn(LuceneBinaryColumn.of(termsData, fieldType().name(), StringField.TYPE_NOT_STORED));
            }
            if (stored) {
                ctx.addColumn(LuceneBinaryColumn.of(termsData, fieldType().name(), BOOL_STORED_FIELD_TYPE));
            }
        }
        // As for numbers, the row path records array element positions for source values only.
        if (origin == ColumnOrigin.SOURCE && offsetsFieldName != null && outData.kind() == EscfColumnKind.ARRAY) {
            LuceneBinaryColumn offsets = ColumnarOffsetsBuilder.build(
                EscfColumn.from(outData),
                offsetsFieldName,
                ctx.recycler(),
                ctx::addResource
            );
            if (offsets != null) {
                ctx.addColumn(offsets);
            }
        }
    }

    private static boolean holdsArray(EscfColumn source) {
        if (source.kind() == EscfColumnKind.ARRAY) {
            return true;
        }
        if (source.kind() != EscfColumnKind.UNION) {
            return false;
        }
        for (int doc = 0; doc < source.docCount(); doc++) {
            final byte type = source.getTypeByte(doc);
            if (type == SourceValueType.FIXED_ARRAY || type == SourceValueType.UNION_ARRAY) {
                return true;
            }
        }
        return false;
    }

    private EscfColumnData booleansToLongs(EscfColumn source, Recycler<BytesRef> recycler, BatchMalformedValues malformed) {
        try (EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler)) {
            builder.lockScalar(EscfColumnKind.LONG);
            if (source.kind() == EscfColumnKind.BOOL) {
                FixedBitSet boolValues = source.columnData().values();
                PresentDocIterator it = source.presentDocs();
                for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
                    builder.setLong(doc, (boolValues != null && boolValues.get(doc)) ? 1L : 0L);
                }
            } else {
                // retainValues=false: each value is consumed (or copied by malformed.record) before the cursor advances.
                final EscfColumnTransforms.TypedUtf8Cursor cursor = EscfColumnTransforms.typedUtf8Cursor(source, false);
                for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                    final BytesRef value = cursor.value();
                    if (value == null) {
                        if (nullValue != null) {
                            builder.setLong(doc, nullValue ? 1L : 0L);
                        } else if (offsetsFieldName != null && source.isNull(doc) == false) {
                            // A null inside the field's own array takes a null offsets slot on the row path, which the columnar offsets
                            // sidecar does not emit. A bare null is the field being absent and records nothing.
                            throw new UnsupportedOperationException(
                                "mapColumnBatch: null array element in boolean field [" + fullPath() + "] records a null offsets slot"
                            );
                        }
                        continue;
                    }
                    final byte type = cursor.valueType();
                    switch (type) {
                        case SourceValueType.TRUE -> builder.setLong(doc, 1L);
                        case SourceValueType.FALSE -> builder.setLong(doc, 0L);
                        case SourceValueType.STRING -> {
                            if (Booleans.isBoolean(value.bytes, value.offset, value.length)) {
                                builder.setLong(doc, Booleans.parseBoolean(value.bytes, value.offset, value.length) ? 1L : 0L);
                            } else if (value.utf8ToString().isBlank()) {
                                // As on the row path, a blank string reads as false.
                                builder.setLong(doc, 0L);
                            } else {
                                malformed.record(doc, cursor);
                            }
                        }
                        // The row path's parser rejects a number as a boolean, so it is malformed.
                        case SourceValueType.INT, SourceValueType.LONG, SourceValueType.FLOAT, SourceValueType.DOUBLE -> malformed.record(
                            doc,
                            cursor
                        );
                        // The cursor reports a null as a null value and flattens arrays, so nothing else reaches here.
                        default -> throw new IllegalStateException(
                            "unexpected value type [" + SourceValueType.name(type) + "] for boolean field [" + fullPath() + "]"
                        );
                    }
                }
            }
            return builder.finish(source.docCount());
        }
    }

    private EscfColumnData booleansToTerms(EscfColumnData longData, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler)) {
            builder.lockScalar(EscfColumnKind.STRING);
            LongTupleCursor cursor = EscfColumn.from(longData).longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                builder.setString(doc, cursor.longValue() != 0L ? Values.TRUE : Values.FALSE);
            }
            return builder.finish(longData.docCount());
        }
    }

}
