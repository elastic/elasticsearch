/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.extras;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DoubleValues;
import org.apache.lucene.search.LongValues;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.escf.ColumnarOffsetsBuilder;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.LuceneBinaryColumn;
import org.elasticsearch.escf.LuceneLongColumn;
import org.elasticsearch.escf.PresentDocIterator;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexNumericFieldData;
import org.elasticsearch.index.fielddata.LeafNumericFieldData;
import org.elasticsearch.index.fielddata.SortedNumericDoubleValues;
import org.elasticsearch.index.fielddata.SortedNumericLongValues;
import org.elasticsearch.index.fielddata.SourceValueFetcherSortedDoubleIndexFieldData;
import org.elasticsearch.index.fielddata.plain.LeafDoubleFieldData;
import org.elasticsearch.index.fielddata.plain.SortedNumericIndexFieldData;
import org.elasticsearch.index.mapper.BatchMappingContext;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockSourceReader;
import org.elasticsearch.index.mapper.ColumnarNullPolicy;
import org.elasticsearch.index.mapper.CompositeSyntheticFieldLoader;
import org.elasticsearch.index.mapper.DocValuesFieldFactory;
import org.elasticsearch.index.mapper.DocumentParserContext;
import org.elasticsearch.index.mapper.FallbackPostMapper;
import org.elasticsearch.index.mapper.FallbackSyntheticSourceBlockLoader;
import org.elasticsearch.index.mapper.FieldArrayContext;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.SimpleMappedFieldType;
import org.elasticsearch.index.mapper.SortedNumericDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.SortedNumericWithOffsetsDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.SourceValueFetcher;
import org.elasticsearch.index.mapper.SubFieldPath;
import org.elasticsearch.index.mapper.TextSearchInfo;
import org.elasticsearch.index.mapper.TimeSeriesParams;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.docvalues.DoublesBlockLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.script.field.DocValuesScriptFieldFactory;
import org.elasticsearch.script.field.ScaledFloatDocValuesField;
import org.elasticsearch.script.field.ToScriptFieldFactory;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.support.TimeSeriesValuesSourceType;
import org.elasticsearch.search.aggregations.support.ValuesSourceType;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParser.Token;
import org.elasticsearch.xcontent.support.AbstractXContentParser;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.elasticsearch.index.mapper.FieldArrayContext.getOffsetsFieldName;

/** A {@link FieldMapper} for scaled floats. Values are internally multiplied
 *  by a scaling factor and rounded to the closest long. */
public class ScaledFloatFieldMapper extends FieldMapper {

    public static final String CONTENT_TYPE = "scaled_float";

    // use the same default as numbers
    private static final Setting<Boolean> COERCE_SETTING = NumberFieldMapper.COERCE_SETTING;

    private static ScaledFloatFieldMapper toType(FieldMapper in) {
        return (ScaledFloatFieldMapper) in;
    }

    public static class Builder extends FieldMapper.Builder {

        private final Parameter<Boolean> indexed;
        private final FieldMapper.DocValuesParameter docValuesParameters;
        private final Parameter<Boolean> stored = Parameter.storeParam(false);

        private final Parameter<Explicit<Boolean>> ignoreMalformed;
        private final Parameter<Explicit<Boolean>> coerce;

        private final Parameter<Double> scalingFactor = new Parameter<>(
            "scaling_factor",
            false,
            () -> null,
            (n, c, o) -> XContentMapValues.nodeDoubleValue(o),
            XContentBuilder::field,
            Objects::toString
        ).addValidator(v -> {
            if (v == null) {
                throw new IllegalArgumentException("Field [scaling_factor] is required");
            }
            if (Double.isFinite(v) == false || v <= 0) {
                throw new IllegalArgumentException("[scaling_factor] must be a positive number, got [" + v + "]");
            }
        });
        private final Parameter<Double> nullValue = new Parameter<>(
            "null_value",
            false,
            () -> null,
            (n, c, o) -> o == null ? null : XContentMapValues.nodeDoubleValue(o),
            XContentBuilder::field,
            Objects::toString
        ).acceptsNull();

        private final Parameter<Map<String, String>> meta = Parameter.metaParam();

        /**
         * Parameter that marks this field as a time series metric defining its time series metric type.
         * For the numeric fields gauge and counter metric types are
         * supported
         */
        private final Parameter<TimeSeriesParams.MetricType> metric;

        private final IndexSettings indexSettings;

        public Builder(String name, IndexSettings indexSettings) {
            super(name);
            this.docValuesParameters = FieldMapper.DocValuesParameter.of(
                FieldMapper.DocValuesParameter.defaultValues(
                    indexSettings,
                    FieldMapper.DocValuesParameter.Values.ENABLED_LOW_CARDINALITY,
                    FieldMapper.DocValuesParameter.Values.Cardinality.LOW,
                    IndexVersions.DOC_VALUES_DEFAULTS_FOR_ALL_MAPPERS
                ),
                indexSettings
            );
            this.ignoreMalformed = Parameter.explicitBoolParam(
                "ignore_malformed",
                true,
                IGNORE_MALFORMED_SETTING.get(indexSettings.getSettings())
            );
            this.coerce = Parameter.explicitBoolParam("coerce", true, COERCE_SETTING.get(indexSettings.getSettings()));
            this.indexed = Parameter.indexParam(() -> {
                if (indexSettings.isIndexDisabledByDefault()) {
                    return false;
                }

                if (indexSettings.getMode().isTsdb()) {
                    var metricType = getMetric().getValue();
                    return metricType != TimeSeriesParams.MetricType.COUNTER && metricType != TimeSeriesParams.MetricType.GAUGE;
                } else {
                    return true;
                }
            });
            this.metric = TimeSeriesParams.metricParam(TimeSeriesParams.MetricType.GAUGE, TimeSeriesParams.MetricType.COUNTER)
                .addValidator(v -> {
                    if (v != null && docValuesParameters.getValue().enabled() == false) {
                        throw new IllegalArgumentException(
                            "Field ["
                                + TimeSeriesParams.TIME_SERIES_METRIC_PARAM
                                + "] requires that ["
                                + docValuesParameters.name
                                + "] is true"
                        );
                    }
                });
            this.indexSettings = indexSettings;
        }

        Builder scalingFactor(double scalingFactor) {
            this.scalingFactor.setValue(scalingFactor);
            return this;
        }

        Builder nullValue(double nullValue) {
            this.nullValue.setValue(nullValue);
            return this;
        }

        public Builder metric(TimeSeriesParams.MetricType metric) {
            this.metric.setValue(metric);
            return this;
        }

        private Parameter<TimeSeriesParams.MetricType> getMetric() {
            return metric;
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] {
                indexed,
                docValuesParameters,
                docValuesParameters.multiValue(),
                docValuesParameters.nullability(),
                docValuesParameters.onFailure(),
                stored,
                ignoreMalformed,
                meta,
                scalingFactor,
                coerce,
                nullValue,
                metric };
        }

        private IndexType indexType() {
            if (indexed.getValue()) {
                return IndexType.points(true, docValuesParameters.getValue().enabled());
            }
            if (docValuesParameters.getValue().enabled()) {
                if (indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.STANDARD_INDEXES_USE_SKIPPERS)
                    && indexSettings.useDocValuesSkipper()) {
                    return IndexType.skippers();
                }
            }
            return IndexType.points(false, docValuesParameters.getValue().enabled());
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        @Override
        public ScaledFloatFieldMapper build(MapperBuilderContext context) {
            String offsetsFieldName = getOffsetsFieldName(
                context,
                indexSettings.sourceKeepMode(),
                docValuesParameters.getValue().enabled(),
                stored.getValue(),
                this,
                indexSettings.getIndexVersionCreated(),
                IndexVersions.SYNTHETIC_SOURCE_STORE_ARRAYS_NATIVELY_SCALED_FLOAT,
                indexSettings.getMode().isStrictColumnar(),
                docValuesParameters.getValue().multiValue()
            );
            boolean readInArrayOrder = offsetsFieldName != null
                && docValuesParameters.getValue().multiValue()
                && indexSettings.getMode().isStrictColumnar();
            ScaledFloatFieldType type = new ScaledFloatFieldType(
                context.buildFullName(leafName()),
                indexType(),
                stored.getValue(),
                meta.getValue(),
                scalingFactor.getValue(),
                nullValue.getValue(),
                metric.getValue(),
                indexSettings.getMode(),
                coerce.getValue().value(),
                context.isSourceSynthetic(),
                readInArrayOrder
            );
            return new ScaledFloatFieldMapper(
                leafName(),
                type,
                builderParams(this, context),
                context.isSourceSynthetic(),
                this,
                offsetsFieldName
            );
        }
    }

    public static final TypeParser PARSER = new TypeParser((n, c) -> new Builder(n, c.getIndexSettings()));

    public static final class ScaledFloatFieldType extends SimpleMappedFieldType {

        private final double scalingFactor;
        private final Double nullValue;
        private final TimeSeriesParams.MetricType metricType;
        private final IndexMode indexMode;
        private final boolean coerce;
        private final boolean isSyntheticSource;
        private final boolean readInArrayOrder;

        public ScaledFloatFieldType(
            String name,
            IndexType indexType,
            boolean stored,
            Map<String, String> meta,
            double scalingFactor,
            Double nullValue,
            TimeSeriesParams.MetricType metricType,
            IndexMode indexMode,
            boolean coerce,
            boolean isSyntheticSource
        ) {
            this(name, indexType, stored, meta, scalingFactor, nullValue, metricType, indexMode, coerce, isSyntheticSource, false);
        }

        public ScaledFloatFieldType(
            String name,
            IndexType indexType,
            boolean stored,
            Map<String, String> meta,
            double scalingFactor,
            Double nullValue,
            TimeSeriesParams.MetricType metricType,
            IndexMode indexMode,
            boolean coerce,
            boolean isSyntheticSource,
            boolean readInArrayOrder
        ) {
            super(name, indexType, stored, meta);
            this.scalingFactor = scalingFactor;
            this.nullValue = nullValue;
            this.metricType = metricType;
            this.indexMode = indexMode;
            this.coerce = coerce;
            this.isSyntheticSource = isSyntheticSource;
            this.readInArrayOrder = readInArrayOrder;
        }

        public ScaledFloatFieldType(String name, double scalingFactor) {
            this(name, scalingFactor, true);
        }

        public ScaledFloatFieldType(String name, double scalingFactor, boolean indexed) {
            this(name, IndexType.points(indexed, true), false, Collections.emptyMap(), scalingFactor, null, null, null, false, false);
        }

        public double getScalingFactor() {
            return scalingFactor;
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public boolean mayExistInIndex(SearchExecutionContext context) {
            return context.fieldExistsInIndex(name());
        }

        @Override
        public boolean isSearchable() {
            return indexType.hasPoints() || hasDocValues();
        }

        @Override
        public TextSearchInfo getTextSearchInfo() {
            return TextSearchInfo.SIMPLE_MATCH_WITHOUT_TERMS;
        }

        @Override
        public Query termQuery(Object value, SearchExecutionContext context) {
            failIfNotIndexedNorDocValuesFallback(context);
            long scaledValue = Math.round(scale(value));
            return NumberFieldMapper.NumberType.LONG.termQuery(name(), scaledValue, indexType());
        }

        @Override
        public Query termsQuery(Collection<?> values, SearchExecutionContext context) {
            failIfNotIndexedNorDocValuesFallback(context);
            if (indexType.hasPoints()) {
                List<Long> scaledValues = new ArrayList<>(values.size());
                for (Object value : values) {
                    long scaledValue = Math.round(scale(value));
                    scaledValues.add(scaledValue);
                }
                return NumberFieldMapper.NumberType.LONG.termsQuery(name(), Collections.unmodifiableList(scaledValues));
            } else {
                return super.termsQuery(values, context);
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
            Long lo = null;
            if (lowerTerm != null) {
                double dValue = scale(lowerTerm);
                if (includeLower == false) {
                    dValue = Math.nextUp(dValue);
                }
                lo = Math.round(Math.ceil(dValue));
            }
            Long hi = null;
            if (upperTerm != null) {
                double dValue = scale(upperTerm);
                if (includeUpper == false) {
                    dValue = Math.nextDown(dValue);
                }
                hi = Math.round(Math.floor(dValue));
            }
            return NumberFieldMapper.NumberType.LONG.rangeQuery(
                name(),
                lo,
                hi,
                true,
                true,
                hasDocValues(),
                context,
                indexType.hasPoints(),
                indexType.hasTerms()
            );
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            if (IndexMode.isTsdb(indexMode) && metricType == TimeSeriesParams.MetricType.COUNTER) {
                // Counters are not supported by ESQL so we load them in null
                return ConstantNull.INSTANCE;
            }
            if (hasDocValues() && (blContext.fieldExtractPreference() != FieldExtractPreference.STORED || isSyntheticSource)) {
                return new DoublesBlockLoader(name(), l -> l / scalingFactor, readInArrayOrder);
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
                        return factory.doubles(expectedCount);
                    }
                };
            }
            var valueFetcher = sourceValueFetcher(blContext.sourcePaths(name()), blContext.indexSettings());
            BlockSourceReader.LeafIteratorLookup lookup = hasDocValues() == false && isStored()
                // We only write the field names field if there aren't doc values
                ? BlockSourceReader.lookupFromFieldNames(blContext.fieldNames(), name())
                : BlockSourceReader.lookupMatchingAll();
            return new BlockSourceReader.DoublesBlockLoader(valueFetcher, lookup);
        }

        private FallbackSyntheticSourceBlockLoader.Reader<?> fallbackSyntheticSourceBlockLoaderReader() {
            var nullValueAdjusted = nullValue != null ? adjustSourceValue(nullValue, scalingFactor) : null;

            return new FallbackSyntheticSourceBlockLoader.SingleValueReader<Double>(nullValue) {
                @Override
                public void convertValue(Object value, List<Double> accumulator) {
                    if (coerce && value.equals("")) {
                        if (nullValueAdjusted != null) {
                            accumulator.add(nullValueAdjusted);
                        }
                    }

                    try {
                        // Convert to doc_values format
                        var converted = adjustSourceValue(NumberFieldMapper.NumberType.objectToDouble(value), scalingFactor);
                        accumulator.add(converted);
                    } catch (Exception e) {
                        // Malformed value, skip it
                    }
                }

                @Override
                protected void parseNonNullValue(XContentParser parser, List<Double> accumulator) throws IOException {
                    // Aligned with implementation of `parseCreateField(XContentParser)`
                    if (coerce && parser.currentToken() == XContentParser.Token.VALUE_STRING && parser.textLength() == 0) {
                        if (nullValueAdjusted != null) {
                            accumulator.add(nullValueAdjusted);
                        }
                    }

                    try {
                        double value = parser.doubleValue(coerce);
                        // Convert to doc_values format
                        var converted = adjustSourceValue(value, scalingFactor);
                        accumulator.add(converted);
                    } catch (Exception e) {
                        // Malformed value, skip it
                    }
                }

                @Override
                public void writeToBlock(List<Double> values, BlockLoader.Builder blockBuilder) {
                    var longBuilder = (BlockLoader.DoubleBuilder) blockBuilder;

                    for (var value : values) {
                        longBuilder.appendDouble(value);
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

            ValuesSourceType valuesSourceType = IndexMode.isTsdb(indexMode) && metricType == TimeSeriesParams.MetricType.COUNTER
                ? TimeSeriesValuesSourceType.COUNTER
                : IndexNumericFieldData.NumericType.LONG.getValuesSourceType();
            if ((operation == FielddataOperation.SEARCH || operation == FielddataOperation.SCRIPT) && hasDocValues()) {
                return (cache, breakerService) -> {
                    final IndexNumericFieldData scaledValues = new SortedNumericIndexFieldData.Builder(
                        name(),
                        IndexNumericFieldData.NumericType.LONG,
                        valuesSourceType,
                        (dv, n) -> {
                            throw new UnsupportedOperationException();
                        },
                        indexType
                    ).build(cache, breakerService);
                    return new ScaledFloatIndexFieldData(scaledValues, scalingFactor, ScaledFloatDocValuesField::new);
                };
            }

            if (operation == FielddataOperation.SCRIPT) {
                SearchLookup searchLookup = fieldDataContext.lookupSupplier().get();
                Set<String> sourcePaths = fieldDataContext.sourcePathsLookup().apply(name());

                return new SourceValueFetcherSortedDoubleIndexFieldData.Builder(
                    name(),
                    valuesSourceType,
                    sourceValueFetcher(sourcePaths, fieldDataContext.indexSettings()),
                    searchLookup,
                    ScaledFloatDocValuesField::new
                );
            }

            throw new IllegalStateException("unknown field data type [" + operation.name() + "]");
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            if (format != null) {
                throw new IllegalArgumentException("Field [" + name() + "] of type [" + typeName() + "] doesn't support formats.");
            }
            return sourceValueFetcher(
                context.isSourceEnabled() ? context.sourcePath(name()) : Collections.emptySet(),
                context.getIndexSettings()
            );
        }

        private SourceValueFetcher sourceValueFetcher(Set<String> sourcePaths, IndexSettings indexSettings) {
            return new SourceValueFetcher(sourcePaths, nullValue, indexSettings.getIgnoredSourceFormat()) {
                @Override
                protected Double parseSourceValue(Object value) {
                    double doubleValue;
                    if (value.equals("")) {
                        if (nullValue == null) {
                            return null;
                        }
                        doubleValue = nullValue;
                    } else {
                        doubleValue = NumberFieldMapper.NumberType.objectToDouble(value);
                    }

                    return adjustSourceValue(doubleValue, getScalingFactor());
                }
            };
        }

        // Adjusts precision of a double value so that it looks like it came from doc_values.
        private static Double adjustSourceValue(double value, double scalingFactor) {
            return Math.round(value * scalingFactor) / scalingFactor;
        }

        @Override
        public Object valueForDisplay(Object value) {
            if (value == null) {
                return null;
            }
            return ((Number) value).longValue() / scalingFactor;
        }

        @Override
        public DocValueFormat docValueFormat(String format, ZoneId timeZone) {
            checkNoTimeZone(timeZone);
            if (format == null) {
                return DocValueFormat.RAW;
            }
            return new DocValueFormat.Decimal(format);
        }

        /**
         * Parses input value and multiplies it with the scaling factor.
         * Uses the round-trip of creating a {@link BigDecimal} from the stringified {@code double}
         * input to ensure intuitively exact floating point operations.
         * (e.g. for a scaling factor of 100, JVM behaviour results in {@code 79.99D * 100 ==> 7998.99..} compared to
         * {@code scale(79.99) ==> 7999})
         * @param input Input value to parse floating point num from
         * @return Scaled value
         */
        private double scale(Object input) {
            return new BigDecimal(Double.toString(NumberFieldMapper.NumberType.objectToDouble(input))).multiply(
                BigDecimal.valueOf(scalingFactor)
            ).doubleValue();
        }

        /**
         * If field is a time series metric field, returns its metric type
         * @return the metric type or null
         */
        public TimeSeriesParams.MetricType getMetricType() {
            return metricType;
        }

        @Override
        public String toString() {
            StringBuilder b = new StringBuilder();
            b.append("ScaledFloatFieldType[").append(scalingFactor);
            if (nullValue != null) {
                b.append(", nullValue=").append(nullValue);
            }
            if (metricType != null) {
                b.append(", metricType=").append(metricType);
            }
            return b.append("]").toString();
        }
    }

    private final Explicit<Boolean> ignoreMalformed;
    private final Explicit<Boolean> coerce;
    private final boolean indexed;
    private final FieldMapper.DocValuesParameter.Values docValuesParameters;
    private final boolean stored;
    private final Double nullValue;
    private final double scalingFactor;
    private final boolean isSourceSynthetic;
    private final String offsetsFieldName;
    private final CheckedBiConsumer<XContentBuilder, Comparable<?>, IOException> offsetsFallback;

    private final IndexSettings indexSettings;

    private final DocValuesFieldFactory dvFactory;

    private ScaledFloatFieldMapper(
        String simpleName,
        ScaledFloatFieldType mappedFieldType,
        BuilderParams builderParams,
        boolean isSourceSynthetic,
        Builder builder,
        String offsetsFieldName
    ) {
        super(simpleName, mappedFieldType, builderParams);
        this.isSourceSynthetic = isSourceSynthetic;
        this.indexed = builder.indexed.getValue();
        this.docValuesParameters = builder.docValuesParameters.getValue();
        this.stored = builder.stored.getValue();
        this.scalingFactor = builder.scalingFactor.getValue();
        this.nullValue = builder.nullValue.getValue();
        this.ignoreMalformed = builder.ignoreMalformed.getValue();
        this.coerce = builder.coerce.getValue();
        this.indexSettings = builder.indexSettings;
        this.offsetsFieldName = offsetsFieldName;
        // The recorded value is the scaled long (doc values) representation; decode it like the offsets-aware loader does.
        this.offsetsFallback = (b, v) -> b.value(decodeForSyntheticSource((Long) v, scalingFactor));
        // in parseCreateField(), we call IndexType.points(), which defaults skippers to false
        this.dvFactory = new DocValuesFieldFactory(docValuesParameters.multiValue(), false, indexSettings.getIndexVersionCreated());
    }

    boolean coerce() {
        return coerce.value();
    }

    @Override
    public boolean ignoreMalformed() {
        return ignoreMalformed.value();
    }

    @Override
    public String getOffsetFieldName() {
        return offsetsFieldName;
    }

    public FieldMapper.DocValuesParameter.Values docValuesParameters() {
        return docValuesParameters;
    }

    @Override
    protected boolean shouldEnforceSingleValue(XContentParser.Token token) {
        return docValuesParameters.multiValue() == false && (token != XContentParser.Token.VALUE_NULL || nullValue != null);
    }

    @Override
    protected FieldMapper.DocValuesParameter.Values.OnFailure onFailureBehavior() {
        return docValuesParameters.onFailure();
    }

    @Override
    public boolean isNullable() {
        return docValuesParameters.nullability() || nullValue != null;
    }

    @Override
    protected boolean readsEmptyStringAsNull() {
        // parseCreateField reads an empty string as null when coercing, and rejects it as malformed otherwise.
        return coerce.value();
    }

    @Override
    public ScaledFloatFieldType fieldType() {
        return (ScaledFloatFieldType) super.fieldType();
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        XContentParser parser = context.parser();
        Object value;
        Number numericValue = null;
        if (parser.currentToken() == Token.VALUE_NULL) {
            value = null;
        } else if (coerce.value() && parser.currentToken() == Token.VALUE_STRING && parser.textLength() == 0) {
            value = null;
        } else {
            try {
                numericValue = parser.doubleValue(coerce.value());
            } catch (IllegalArgumentException e) {
                if (ignoreMalformed.value()) {
                    context.addIgnoredField(mappedFieldType.name());
                    if (isSourceSynthetic) {
                        // Save a copy of the field so synthetic source can load it
                        FallbackPostMapper.captureMalformed(context, fullPath(), offsetsFieldName, docValuesParameters.multiValue());
                    }
                    return;
                } else {
                    throw e;
                }
            }
            value = numericValue;
        }

        boolean shouldStoreOffsets = FieldArrayContext.shouldRecordOffsets(context, offsetsFieldName, docValuesParameters.multiValue());

        if (value == null) {
            value = nullValue;
        }

        if (value == null) {
            if (shouldStoreOffsets) {
                context.getOffSetContext().recordNull(context, offsetsFieldName, offsetsFallback);
            }
            return;
        }

        if (numericValue == null) {
            numericValue = NumberFieldMapper.NumberType.objectToDouble(value);
        }

        double doubleValue = numericValue.doubleValue();
        if (Double.isFinite(doubleValue) == false) {
            if (ignoreMalformed.value()) {
                context.addIgnoredField(mappedFieldType.name());
                if (isSourceSynthetic) {
                    // Save a copy of the field so synthetic source can load it
                    FallbackPostMapper.captureMalformed(context, fullPath(), offsetsFieldName, docValuesParameters.multiValue());
                }
                return;
            } else {
                // since we encode to a long, we have no way to carry NaNs and infinities
                throw new IllegalArgumentException("[scaled_float] only supports finite values, but got [" + doubleValue + "]");
            }
        }
        long scaledValue = encode(doubleValue, scalingFactor);

        NumberFieldMapper.NumberType.LONG.addFields(
            context.doc(),
            fieldType().name(),
            scaledValue,
            IndexType.points(indexed, docValuesParameters.enabled()),
            stored,
            dvFactory
        );

        if (shouldStoreOffsets) {
            context.getOffSetContext().recordOffset(offsetsFieldName, scaledValue, offsetsFallback);
        }

        if (docValuesParameters.enabled() == false && (indexed || stored)) {
            context.addToFieldNames(fieldType().name());
        }
    }

    static long encode(double value, double scalingFactor) {
        return Math.round(value * scalingFactor);
    }

    // The field types that NumberType.LONG.addFields emits on the row path.
    private static final IndexableFieldType LONG_FIELD_TYPE = new LongField("_sentinel", 0L, Field.Store.NO).fieldType();
    private static final IndexableFieldType LONG_STORED_ONLY_FIELD_TYPE = new StoredField("_sentinel", 0L).fieldType();

    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        // Without doc values the row path also writes _field_names. A non-finite null_value is malformed on the row path.
        // ignore_malformed is not enforced by mapColumnBatch: a malformed value throws, and the chunk falls back to the row path.
        return docValuesParameters.enabled() && (nullValue == null || Double.isFinite(nullValue));
    }

    @Override
    protected boolean shouldEnforceSingleValueBatch() {
        return docValuesParameters.multiValue() == false;
    }

    /**
     * A BOOL or BINARY column takes the row path before any column is mapped.
     */
    @Override
    public boolean supportsColumnKind(byte kind) {
        return kind == EscfColumnKind.LONG
            || kind == EscfColumnKind.DOUBLE
            || kind == EscfColumnKind.STRING
            || kind == EscfColumnKind.UNION
            || kind == EscfColumnKind.ARRAY;
    }

    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        final boolean recordsOffsets = offsetsFieldName != null && indexSettings.getMode().isStrictColumnar();
        final EscfColumnData outData = switch (source.kind()) {
            case EscfColumnKind.LONG -> scaledFromLongs(source, ctx.recycler());
            case EscfColumnKind.DOUBLE -> scaledFromDoubles(source, ctx.recycler());
            case EscfColumnKind.STRING -> scaledFromStrings(source, ctx.recycler(), false);
            case EscfColumnKind.UNION -> scaledFromUnion(source, ctx.recycler());
            // The cursors of an ARRAY column return one value per element, so an array uses the loop of its element kind.
            case EscfColumnKind.ARRAY -> switch (source.leafValueKind()) {
                case EscfColumnKind.LONG -> scaledFromLongs(source, ctx.recycler());
                case EscfColumnKind.DOUBLE -> scaledFromDoubles(source, ctx.recycler());
                case EscfColumnKind.STRING -> scaledFromStrings(
                    source,
                    ctx.recycler(),
                    // Where nulls are dropped, an empty-string element takes no offsets slot on the row path either.
                    recordsOffsets && ColumnarNullPolicy.dropsNulls(indexSettings) == false
                );
                default -> throw new UnsupportedOperationException(
                    Strings.format(
                        "mapColumnBatch: ESCF array element kind [%s] is not yet supported for field [%s]",
                        EscfColumnKind.name(source.leafValueKind()),
                        fullPath()
                    )
                );
            };
            default -> throw new UnsupportedOperationException(
                Strings.format(
                    "mapColumnBatch: ESCF column kind [%s] is not yet supported for field [%s]",
                    EscfColumnKind.name(source.kind()),
                    fullPath()
                )
            );
        };
        // The scaled column owns its buffers; register it once even though several views may wrap it.
        ctx.addResource(outData);
        final String name = fieldType().name();
        // Like parseCreateField, this never writes a doc values skipper.
        ctx.addColumn(
            LuceneLongColumn.of(outData, name, indexed ? LONG_FIELD_TYPE : SortedNumericDocValuesField.TYPE, LongColumn.NumericKind.LONG)
        );
        if (stored) {
            ctx.addColumn(LuceneLongColumn.of(outData, name, LONG_STORED_ONLY_FIELD_TYPE, LongColumn.NumericKind.LONG));
        }
        if (recordsOffsets && outData.kind() == EscfColumnKind.ARRAY) {
            final LuceneBinaryColumn offsets = ColumnarOffsetsBuilder.build(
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

    private EscfColumnData scaledFromLongs(EscfColumn source, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = newLongColumn(recycler)) {
            final LongTupleCursor cursor = source.longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                // (double) l matches the row path: Jackson uses l2d directly.
                builder.setLong(doc, encodeFinite((double) cursor.longValue()));
            }
            return builder.finish(source.docCount());
        }
    }

    private EscfColumnData scaledFromDoubles(EscfColumn source, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = newLongColumn(recycler)) {
            final LongTupleCursor cursor = source.longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                builder.setLong(doc, encodeFinite(Double.longBitsToDouble(cursor.longValue())));
            }
            return builder.finish(source.docCount());
        }
    }

    private EscfColumnData scaledFromStrings(EscfColumn source, Recycler<BytesRef> recycler, boolean rejectDroppedValues) {
        try (EscfColumnBuilder builder = newLongColumn(recycler)) {
            // retainValues=false: each value is parsed inside the loop body, before the cursor advances.
            final ObjectTupleCursor<BytesRef> cursor = source.bytesRefCursor(false);
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                setFromString(builder, doc, cursor.value(), rejectDroppedValues);
            }
            return builder.finish(source.docCount());
        }
    }

    // A field that has more than one JSON value type in one batch, for example 0, 0.25 and "0.5", is a UNION column.
    private EscfColumnData scaledFromUnion(EscfColumn source, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = newLongColumn(recycler)) {
            final PresentDocIterator docs = source.presentDocs();
            for (int doc = docs.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = docs.nextDoc()) {
                final byte type = source.getTypeByte(doc);
                switch (type) {
                    case SourceValueType.LONG -> builder.setLong(doc, encodeFinite((double) source.getLongValue(doc)));
                    case SourceValueType.DOUBLE, SourceValueType.DOUBLE_TEXT -> builder.setLong(
                        doc,
                        encodeFinite(source.getDoubleValue(doc))
                    );
                    case SourceValueType.STRING -> setFromString(builder, doc, source.getBinaryValue(doc), false);
                    // A null that is the whole value of the field is its null_value or absent, with no offsets slot in any version.
                    case SourceValueType.NULL -> {
                        if (nullValue != null) {
                            builder.setLong(doc, encode(nullValue, scalingFactor));
                        }
                    }
                    // Booleans and arrays in a UNION column stay on the row path.
                    default -> throw new UnsupportedOperationException(
                        Strings.format(
                            "mapColumnBatch: ESCF value type [%s] is not yet supported for field [%s]",
                            SourceValueType.name(type),
                            fullPath()
                        )
                    );
                }
            }
            return builder.finish(source.docCount());
        }
    }

    // rejectDroppedValues: an array element without an output value is a null slot in the row path's offsets, which
    // ColumnarOffsetsBuilder does not emit.
    private void setFromString(EscfColumnBuilder builder, int doc, BytesRef value, boolean rejectDroppedValues) {
        AbstractXContentParser.checkCoerceString(coerce.value(), Double.class);
        if (value.length == 0) {
            // An empty string is a null on the row path.
            if (nullValue != null) {
                builder.setLong(doc, encode(nullValue, scalingFactor));
            } else if (rejectDroppedValues) {
                throw new UnsupportedOperationException(
                    Strings.format("mapColumnBatch: an empty string in an array of field [%s] records a null offsets slot", fullPath())
                );
            }
            // else leave absent — no slot written, validity bit stays clear
            return;
        }
        if (value.length > AbstractXContentParser.MAX_NUMERIC_STRING_LENGTH) {
            throw new IllegalArgumentException(
                "Numeric value length ["
                    + value.length
                    + "] exceeds the maximum of ["
                    + AbstractXContentParser.MAX_NUMERIC_STRING_LENGTH
                    + "]"
            );
        }
        builder.setLong(doc, encodeFinite(Double.parseDouble(value.utf8ToString())));
    }

    private static EscfColumnBuilder newLongColumn(Recycler<BytesRef> recycler) {
        EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler);
        builder.lockScalar(EscfColumnKind.LONG);
        return builder;
    }

    private long encodeFinite(double value) {
        if (Double.isFinite(value) == false) {
            // since we encode to a long, we have no way to carry NaNs and infinities
            throw new IllegalArgumentException("[scaled_float] only supports finite values, but got [" + value + "]");
        }
        return encode(value, scalingFactor);
    }

    private static class ScaledFloatIndexFieldData extends IndexNumericFieldData {

        private final IndexNumericFieldData scaledFieldData;
        private final double scalingFactor;
        private final ToScriptFieldFactory<SortedNumericDoubleValues> toScriptFieldFactory;

        ScaledFloatIndexFieldData(
            IndexNumericFieldData scaledFieldData,
            double scalingFactor,
            ToScriptFieldFactory<SortedNumericDoubleValues> toScriptFieldFactory
        ) {
            this.scaledFieldData = scaledFieldData;
            this.scalingFactor = scalingFactor;
            this.toScriptFieldFactory = toScriptFieldFactory;
        }

        @Override
        public String getFieldName() {
            return scaledFieldData.getFieldName();
        }

        @Override
        public ValuesSourceType getValuesSourceType() {
            return scaledFieldData.getValuesSourceType();
        }

        @Override
        public LeafNumericFieldData load(LeafReaderContext context) {
            return new ScaledFloatLeafFieldData(scaledFieldData.load(context), scalingFactor, toScriptFieldFactory);
        }

        @Override
        public LeafNumericFieldData loadDirect(LeafReaderContext context) throws Exception {
            return new ScaledFloatLeafFieldData(scaledFieldData.loadDirect(context), scalingFactor, toScriptFieldFactory);
        }

        @Override
        protected boolean sortRequiresCustomComparator() {
            /*
             * We need to use a custom comparator because the non-custom
             * comparator wouldn't properly decode the long bits into the
             * double. Sorting on the long representation *would* put the
             * docs in order. We just don't have a way to convert the long
             * into a double the right way afterwords.
             */
            return true;
        }

        @Override
        protected IndexType indexType() {
            return IndexType.NONE; // We don't know how to take advantage of the index with half floats anyway
        }

        @Override
        public NumericType getNumericType() {
            /*
             * {@link ScaledFloatLeafFieldData#getDoubleValues()} transforms the raw long values in `scaled` floats.
             */
            return NumericType.DOUBLE;
        }

    }

    private static class ScaledFloatLeafFieldData extends LeafDoubleFieldData {

        private final LeafNumericFieldData scaledFieldData;
        private final double scalingFactorInverse;
        private final ToScriptFieldFactory<SortedNumericDoubleValues> toScriptFieldFactory;

        ScaledFloatLeafFieldData(
            LeafNumericFieldData scaledFieldData,
            double scalingFactor,
            ToScriptFieldFactory<SortedNumericDoubleValues> toScriptFieldFactory
        ) {
            this.scaledFieldData = scaledFieldData;
            this.scalingFactorInverse = 1d / scalingFactor;
            this.toScriptFieldFactory = toScriptFieldFactory;
        }

        @Override
        public DocValuesScriptFieldFactory getScriptFieldFactory(String name) {
            return toScriptFieldFactory.getScriptFieldFactory(getDoubleValues(), name);
        }

        @Override
        public long ramBytesUsed() {
            return scaledFieldData.ramBytesUsed();
        }

        @Override
        public SortedNumericDoubleValues getDoubleValues() {
            final SortedNumericLongValues values = scaledFieldData.getLongValues();
            // For a singleton field, read straight off the unwrapped LongValues, skipping the
            // extra SortedNumericLongValues.singleton(...) wrapper layer.
            final LongValues singleton = SortedNumericLongValues.unwrapSingleton(values);
            if (singleton != null) {
                var doubleValues = new DoubleValues() {
                    @Override
                    public double doubleValue() throws IOException {
                        return singleton.longValue() * scalingFactorInverse;
                    }

                    @Override
                    public boolean advanceExact(int doc) throws IOException {
                        return singleton.advanceExact(doc);
                    }
                };
                return SortedNumericDoubleValues.singleton(doubleValues, values.docIdIterator());
            }
            return new SortedNumericDoubleValues.SortedNumericLongWrapper(values) {
                @Override
                public double nextValue() throws IOException {
                    return values.nextValue() * scalingFactorInverse;
                }
            };
        }
    }

    private SourceLoader.SyntheticFieldLoader docValuesSyntheticFieldLoader() {
        if (offsetsFieldName != null) {
            var layers = new ArrayList<CompositeSyntheticFieldLoader.Layer>(2);
            layers.add(
                new SortedNumericWithOffsetsDocValuesSyntheticFieldLoaderLayer(
                    fullPath(),
                    offsetsFieldName,
                    (b, value) -> b.value(decodeForSyntheticSource(value, scalingFactor))
                )
            );
            CompositeSyntheticFieldLoader.addFallbackLayers(layers, this, indexSettings);
            return new CompositeSyntheticFieldLoader(leafName(), fullPath(), layers);
        } else {
            var layers = new ArrayList<CompositeSyntheticFieldLoader.Layer>(2);
            layers.add(
                new SortedNumericDocValuesSyntheticFieldLoaderLayer(
                    fullPath(),
                    (b, value) -> b.value(decodeForSyntheticSource(value, scalingFactor))
                )
            );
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

    /**
     * Convert the scaled value back into it's {@code double} representation,
     * attempting to undo {@code Math.round(value * scalingFactor)}. It's
     * important that "round tripping" a value into the index, back out, and
     * then back in yields the same index. That's important because we use
     * the synthetic source produced by these this for reindex.
     * <p>
     * The tricky thing about undoing {@link Math#round} is that it
     * "saturates" to {@link Long#MAX_VALUE} when the {@code double} that
     * it's given is too large to fit into a {@code long}. And
     * {@link Long#MIN_VALUE} for {@code double}s that are too small. But
     * {@code Long.MAX_VALUE / scalingFactor} doesn't always yield a value
     * that would saturate. In other words, sometimes:
     * <pre>{@code
     *   long scaled1 = Math.round(BIG * scalingFactor);
     *   assert scaled1 == Long.MAX_VALUE;
     *   double decoded = scaled1 / scalingFactor;
     *   long scaled2 = Math.round(decoded * scalingFactor);
     *   assert scaled2 != Long.MAX_VALUE;
     * }</pre>
     * <p>
     * This can happen sometimes with regular old rounding too, in situations that
     * aren't entirely clear at the moment. We work around this by detecting when
     * the round trip wouldn't produce the same encoded value and artificially
     * bumping them up by a single digit in the last place towards the direction
     * that would make the round trip consistent. Bumping by a single digit in
     * the last place is always enough to correct the tiny errors that can sneak
     * in from the unexpected rounding.
     */
    static double decodeForSyntheticSource(long scaledValue, double scalingFactor) {
        double v = scaledValue / scalingFactor;

        // If original double value is close to MAX_VALUE
        // and rounding is performed in the direction of the same infinity
        // it is possible to "overshoot" infinity during reconstruction.
        // E.g. for a value close to Double.MAX_VALUE "true" scaled value is 10.5
        // and with rounding it becomes 11.
        // Now, because of that rounding difference, 11 divided by scaling factor goes into infinity.
        // There is nothing we can do about it so we'll return the closest finite value to infinity
        // which is MAX_VALUE.
        if (Double.isInfinite(v)) {
            var sign = v == Double.POSITIVE_INFINITY ? 1 : -1;
            return sign * Double.MAX_VALUE;
        }

        long reenc = Math.round(v * scalingFactor);
        if (reenc != scaledValue) {
            if (reenc > scaledValue) {
                v -= Math.ulp(v);
            } else {
                v += Math.ulp(v);
            }
            assert Math.round(v * scalingFactor) == scaledValue : Math.round(v * scalingFactor) + " != " + scaledValue;
        }
        return v;
    }
}
