/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.unsignedlong;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSortSortedNumericDocValuesRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.Numbers;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.recycler.Recycler;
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
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.SimpleMappedFieldType;
import org.elasticsearch.index.mapper.SortedNumericDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.SortedNumericWithOffsetsDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.SourceValueFetcher;
import org.elasticsearch.index.mapper.SubFieldPath;
import org.elasticsearch.index.mapper.TextSearchInfo;
import org.elasticsearch.index.mapper.TimeSeriesParams;
import org.elasticsearch.index.mapper.TimeSeriesParams.MetricType;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.docvalues.LongsBlockLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.support.TimeSeriesValuesSourceType;
import org.elasticsearch.search.aggregations.support.ValuesSourceType;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

import static org.elasticsearch.index.mapper.FieldArrayContext.getOffsetsFieldName;
import static org.elasticsearch.index.mapper.FieldMapper.Parameter.useTimeSeriesDocValuesSkippers;
import static org.elasticsearch.xpack.unsignedlong.UnsignedLongLeafFieldData.convertUnsignedLongToDouble;

public class UnsignedLongFieldMapper extends FieldMapper {
    public static final String CONTENT_TYPE = "unsigned_long";

    private static final long MASK_2_63 = 0x8000000000000000L;
    static final BigInteger BIGINTEGER_2_64_MINUS_ONE = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE); // 2^64 -1
    private static final BigDecimal BIGDECIMAL_2_64_MINUS_ONE = new BigDecimal(BIGINTEGER_2_64_MINUS_ONE);

    private static UnsignedLongFieldMapper toType(FieldMapper in) {
        return (UnsignedLongFieldMapper) in;
    }

    public static final class Builder extends FieldMapper.DimensionBuilder {
        private final Parameter<Boolean> indexed;
        private final FieldMapper.DocValuesParameter docValuesParameters;
        private final Parameter<Boolean> stored = Parameter.storeParam(false);
        private final Parameter<Explicit<Boolean>> ignoreMalformed;
        private final Parameter<String> nullValue;
        private final Parameter<Map<String, String>> meta = Parameter.metaParam();

        /**
         * Parameter that marks this field as a time series dimension.
         */
        private final Parameter<Boolean> dimension;

        /**
         * Parameter that marks this field as a time series metric defining its time series metric type.
         * For the numeric fields gauge and counter metric types are
         * supported
         */
        private final Parameter<MetricType> metric;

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
            this.nullValue = new Parameter<>(
                "null_value",
                false,
                () -> null,
                (n, c, o) -> parseNullValueAsString(o),
                XContentBuilder::field,
                Objects::toString
            ).acceptsNull();
            this.dimension = TimeSeriesParams.dimensionParam(() -> docValuesParameters.get().enabled());
            this.indexed = Parameter.indexParam(() -> {
                if (indexSettings.isIndexDisabledByDefault()) {
                    return false;
                }

                if (useTimeSeriesDocValuesSkippers(indexSettings, dimension.get())) {
                    return false;
                }
                if (indexSettings.getMode().isTsdb()) {
                    var metricType = getMetric().getValue();
                    return metricType != MetricType.COUNTER && metricType != MetricType.GAUGE;
                } else {
                    return true;
                }
            });

            this.metric = TimeSeriesParams.metricParam(MetricType.GAUGE, MetricType.COUNTER).addValidator(v -> {
                if (v != null && docValuesParameters.getValue().enabled() == false) {
                    throw new IllegalArgumentException(
                        "Field [" + TimeSeriesParams.TIME_SERIES_METRIC_PARAM + "] requires that [" + docValuesParameters.name + "] is true"
                    );
                }
            }).precludesParameters(dimension);

            this.indexSettings = indexSettings;
        }

        private String parseNullValueAsString(Object o) {
            if (o == null) return null;
            try {
                parseUnsignedLong(o); // confirm that null_value is a proper unsigned_long
                return (o instanceof BytesRef) ? ((BytesRef) o).utf8ToString() : o.toString();
            } catch (Exception e) {
                throw new MapperParsingException("Error parsing [null_value] on field [" + leafName() + "]: " + e.getMessage(), e);
            }
        }

        Builder nullValue(String nullValue) {
            this.nullValue.setValue(nullValue);
            return this;
        }

        public Builder dimension(boolean dimension) {
            this.dimension.setValue(dimension);
            return this;
        }

        public Builder metric(MetricType metric) {
            this.metric.setValue(metric);
            return this;
        }

        private Parameter<MetricType> getMetric() {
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
                nullValue,
                meta,
                dimension,
                metric };
        }

        Number parsedNullValue() {
            if (nullValue.getValue() == null) {
                return null;
            }
            long parsed = parseUnsignedLong(nullValue.getValue());
            return parsed >= 0 ? parsed : BigInteger.valueOf(parsed).and(BIGINTEGER_2_64_MINUS_ONE);
        }

        private IndexType indexType() {
            if (indexed.get() == false && docValuesParameters.get().enabled()) {
                if (useTimeSeriesDocValuesSkippers(indexSettings, dimension.get())) {
                    return IndexType.skippers();
                }
                if (indexSettings.useDocValuesSkipper()
                    && indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.STANDARD_INDEXES_USE_SKIPPERS)) {
                    return IndexType.skippers();
                }
            }
            return IndexType.points(indexed.get(), docValuesParameters.get().enabled());
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        @Override
        public UnsignedLongFieldMapper build(MapperBuilderContext context) {
            if (inheritDimensionParameterFromParentObject(context)) {
                dimension.setValue(true);
            }
            String offsetsFieldName = getOffsetsFieldName(
                context,
                indexSettings.sourceKeepMode(),
                docValuesParameters.getValue().enabled(),
                stored.getValue(),
                this,
                indexSettings.getIndexVersionCreated(),
                IndexVersions.SYNTHETIC_SOURCE_STORE_ARRAYS_NATIVELY_UNSIGNED_LONG,
                indexSettings.getMode().isStrictColumnar(),
                docValuesParameters.getValue().multiValue()
            );

            boolean readInArrayOrder = offsetsFieldName != null
                && docValuesParameters.getValue().multiValue()
                && indexSettings.getMode().isStrictColumnar();

            UnsignedLongFieldType fieldType = new UnsignedLongFieldType(
                context.buildFullName(leafName()),
                indexType(),
                stored.getValue(),
                parsedNullValue(),
                meta.getValue(),
                dimension.getValue(),
                metric.getValue(),
                indexSettings.getMode(),
                context.isSourceSynthetic(),
                readInArrayOrder
            );
            return new UnsignedLongFieldMapper(
                leafName(),
                fieldType,
                builderParams(this, context),
                context.isSourceSynthetic(),
                this,
                offsetsFieldName
            );
        }
    }

    public static final TypeParser PARSER = new TypeParser((n, c) -> new Builder(n, c.getIndexSettings()));

    // The recorded value is the sortable signed long (doc values) representation; format it like the offsets-aware loader does.
    private static final CheckedBiConsumer<XContentBuilder, Comparable<?>, IOException> OFFSETS_FALLBACK = (b, v) -> b.value(
        DocValueFormat.UNSIGNED_LONG_SHIFTED.format((Long) v)
    );

    public static final class UnsignedLongFieldType extends SimpleMappedFieldType {

        private final Number nullValueFormatted;
        private final boolean isDimension;
        private final MetricType metricType;
        private final IndexMode indexMode;
        private final boolean isSyntheticSource;
        private final boolean readInArrayOrder;

        public UnsignedLongFieldType(
            String name,
            IndexType indexType,
            boolean isStored,
            Number nullValueFormatted,
            Map<String, String> meta,
            boolean isDimension,
            MetricType metricType,
            IndexMode indexMode,
            boolean isSyntheticSource
        ) {
            this(name, indexType, isStored, nullValueFormatted, meta, isDimension, metricType, indexMode, isSyntheticSource, false);
        }

        public UnsignedLongFieldType(
            String name,
            IndexType indexType,
            boolean isStored,
            Number nullValueFormatted,
            Map<String, String> meta,
            boolean isDimension,
            MetricType metricType,
            IndexMode indexMode,
            boolean isSyntheticSource,
            boolean readInArrayOrder
        ) {
            super(name, indexType, isStored, meta);
            this.nullValueFormatted = nullValueFormatted;
            this.isDimension = isDimension;
            this.metricType = metricType;
            this.indexMode = indexMode;
            this.isSyntheticSource = isSyntheticSource;
            this.readInArrayOrder = readInArrayOrder;
        }

        public UnsignedLongFieldType(String name) {
            this(name, IndexType.points(true, true), false, null, Collections.emptyMap(), false, null, null, false);
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public TextSearchInfo getTextSearchInfo() {
            return TextSearchInfo.SIMPLE_MATCH_WITHOUT_TERMS;
        }

        @Override
        public boolean mayExistInIndex(SearchExecutionContext context) {
            return context.fieldExistsInIndex(name());
        }

        @Override
        public Query termQuery(Object value, SearchExecutionContext context) {
            failIfNotIndexedNorDocValuesFallback(context);
            Long longValue = parseTerm(value);
            if (longValue == null) {
                return Queries.NO_DOCS_INSTANCE;
            }
            long sortableValue = unsignedToSortableSignedLong(longValue);
            if (indexType.hasPoints() == false) {
                return SortedNumericDocValuesField.newSlowRangeQuery(name(), sortableValue, sortableValue);
            }
            return LongPoint.newExactQuery(name(), sortableValue);
        }

        @Override
        public Query termsQuery(Collection<?> values, SearchExecutionContext context) {
            failIfNotIndexedNorDocValuesFallback(context);
            if (indexType.hasPoints() == false) {
                // Without a point index the set has to be matched as a disjunction of per-value
                // doc-values queries, which termQuery already builds.
                return super.termsQuery(values, context);
            }
            long[] lvalues = new long[values.size()];
            int upTo = 0;
            for (Object value : values) {
                Long longValue = parseTerm(value);
                if (longValue != null) {
                    lvalues[upTo++] = unsignedToSortableSignedLong(longValue);
                }
            }
            if (upTo == 0) {
                return Queries.NO_DOCS_INSTANCE;
            }
            if (upTo != lvalues.length) {
                lvalues = Arrays.copyOf(lvalues, upTo);
            }
            return LongPoint.newSetQuery(name(), lvalues);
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
            long l = Long.MIN_VALUE;
            long u = Long.MAX_VALUE;
            if (lowerTerm != null) {
                Long lt = parseLowerRangeTerm(lowerTerm, includeLower);
                if (lt == null) return Queries.NO_DOCS_INSTANCE;
                l = unsignedToSortableSignedLong(lt);
            }
            if (upperTerm != null) {
                Long ut = parseUpperRangeTerm(upperTerm, includeUpper);
                if (ut == null) return Queries.NO_DOCS_INSTANCE;
                u = unsignedToSortableSignedLong(ut);
            }
            if (l > u) return Queries.NO_DOCS_INSTANCE;

            Query query;
            if (indexType.hasPoints()) {
                query = LongPoint.newRangeQuery(name(), l, u);
                if (hasDocValues()) {
                    Query dvQuery = SortedNumericDocValuesField.newSlowRangeQuery(name(), l, u);
                    query = new IndexOrDocValuesQuery(query, dvQuery);
                }
            } else {
                query = SortedNumericDocValuesField.newSlowRangeQuery(name(), l, u);
            }
            if (hasDocValues() && context.canUseIndexSortRangeQuery(name())) {
                query = new IndexSortSortedNumericDocValuesRangeQuery(name(), l, u, query);
            }
            return query;
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            if (IndexMode.isTsdb(indexMode) && metricType == TimeSeriesParams.MetricType.COUNTER) {
                // Counters are not supported by ESQL so we load them in null
                return ConstantNull.INSTANCE;
            }
            if (hasDocValues() && (blContext.fieldExtractPreference() != FieldExtractPreference.STORED || isSyntheticSource)) {
                return new LongsBlockLoader(name(), readInArrayOrder);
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
                        return factory.longs(expectedCount);
                    }
                };
            }

            var ignoredSourceFormat = blContext.indexSettings().getIgnoredSourceFormat();
            var valueFetcher = new SourceValueFetcher(blContext.sourcePaths(name()), nullValueFormatted, ignoredSourceFormat) {
                @Override
                protected Object parseSourceValue(Object value) {
                    if (value.equals("")) {
                        // `nullValueFormatted` is an unsigned value formatted for human use
                        // but block loaders operate with encoded signed 64 bit values
                        // because this is the format doc_values use.
                        // So we need to perform this conversion.
                        return unsignedToSortableSignedLong(parseUnsignedLong(nullValueFormatted));
                    }
                    return unsignedToSortableSignedLong(parseUnsignedLong(value));
                }
            };
            BlockSourceReader.LeafIteratorLookup lookup = hasDocValues() == false && isStored()
                // We only write the field names field if there aren't doc values
                ? BlockSourceReader.lookupFromFieldNames(blContext.fieldNames(), name())
                : BlockSourceReader.lookupMatchingAll();
            return new BlockSourceReader.LongsBlockLoader(valueFetcher, lookup);
        }

        private FallbackSyntheticSourceBlockLoader.Reader<?> fallbackSyntheticSourceBlockLoaderReader() {
            var nullValueEncoded = nullValueFormatted != null
                ? (Number) unsignedToSortableSignedLong(parseUnsignedLong(nullValueFormatted))
                : null;
            return new FallbackSyntheticSourceBlockLoader.SingleValueReader<Number>(nullValueFormatted) {
                @Override
                public void convertValue(Object value, List<Number> accumulator) {
                    if (value.equals("")) {
                        if (nullValueEncoded != null) {
                            accumulator.add(nullValueEncoded);
                        }
                    }

                    try {
                        // Convert to doc_values format
                        var converted = unsignedToSortableSignedLong(parseUnsignedLong(value));
                        accumulator.add(converted);
                    } catch (Exception e) {
                        // Malformed value, skip it
                    }
                }

                @Override
                protected void parseNonNullValue(XContentParser parser, List<Number> accumulator) throws IOException {
                    // Aligned with implementation of `parseCreateField(XContentParser)`
                    if (parser.currentToken() == XContentParser.Token.VALUE_STRING && parser.textLength() == 0) {
                        if (nullValueEncoded != null) {
                            accumulator.add(nullValueEncoded);
                        }
                    }

                    try {
                        Long rawValue;
                        if (parser.currentToken() == XContentParser.Token.VALUE_NUMBER) {
                            rawValue = parseUnsignedLong(parser.numberValue());
                        } else {
                            rawValue = parseUnsignedLong(parser.text());
                        }

                        // Convert to doc_values format
                        var converted = unsignedToSortableSignedLong(rawValue);
                        accumulator.add(converted);
                    } catch (Exception e) {
                        // Malformed value, skip it
                    }
                }

                @Override
                public void writeToBlock(List<Number> values, BlockLoader.Builder blockBuilder) {
                    var longBuilder = (BlockLoader.LongBuilder) blockBuilder;

                    for (var value : values) {
                        longBuilder.appendLong(value.longValue());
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
                    final IndexNumericFieldData signedLongValues = new SortedNumericIndexFieldData.Builder(
                        name(),
                        IndexNumericFieldData.NumericType.LONG,
                        valuesSourceType,
                        (dv, n) -> {
                            throw new UnsupportedOperationException();
                        },
                        indexType
                    ).build(cache, breakerService);
                    return new UnsignedLongIndexFieldData(signedLongValues, UnsignedLongDocValuesField::new, indexType);
                };
            }

            if (operation == FielddataOperation.SCRIPT) {
                SearchLookup searchLookup = fieldDataContext.lookupSupplier().get();
                Set<String> sourcePaths = fieldDataContext.sourcePathsLookup().apply(name());

                return new SourceValueFetcherSortedUnsignedLongIndexFieldData.Builder(
                    name(),
                    valuesSourceType,
                    sourceValueFetcher(sourcePaths, fieldDataContext.indexSettings()),
                    searchLookup,
                    UnsignedLongDocValuesField::new
                );
            }

            throw new IllegalStateException("unknown field data operation [" + operation.name() + "]");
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
            return new SourceValueFetcher(sourcePaths, nullValueFormatted, indexSettings.getIgnoredSourceFormat()) {
                @Override
                protected Object parseSourceValue(Object value) {
                    if (value.equals("")) {
                        return nullValueFormatted;
                    }
                    long ulValue = parseUnsignedLong(value);
                    if (ulValue >= 0) {
                        return ulValue;
                    } else {
                        return BigInteger.valueOf(ulValue).and(BIGINTEGER_2_64_MINUS_ONE);
                    }
                }
            };
        }

        @Override
        public Object valueForDisplay(Object value) {
            if (value == null) {
                return null;
            }
            return value;
        }

        @Override
        public DocValueFormat docValueFormat(String format, ZoneId timeZone) {
            checkNoTimeZone(timeZone);
            return DocValueFormat.UNSIGNED_LONG_SHIFTED;
        }

        @Override
        public Function<byte[], Number> pointReaderIfPossible() {
            if (indexType.hasPoints()) {
                // convert from the shifted value back to the original value
                return (value) -> convertUnsignedLongToDouble(LongPoint.decodeDimension(value, 0));
            }
            return null;
        }

        @Override
        public CollapseType collapseType() {
            return CollapseType.NUMERIC;
        }

        /**
         * Parses value to unsigned long for Term Query
         * @param value to to parse
         * @return parsed value, if a value represents an unsigned long in the range [0, 18446744073709551615]
         *         null, if a value represents some other number
         *         throws an exception if a value is wrongly formatted number
         */
        static Long parseTerm(Object value) {
            if (value instanceof Number) {
                if ((value instanceof Long) || (value instanceof Integer) || (value instanceof Short) || (value instanceof Byte)) {
                    long lv = ((Number) value).longValue();
                    if (lv >= 0) {
                        return lv;
                    }
                } else if (value instanceof BigInteger bigIntegerValue) {
                    if (bigIntegerValue.compareTo(BigInteger.ZERO) >= 0 && bigIntegerValue.compareTo(BIGINTEGER_2_64_MINUS_ONE) <= 0) {
                        return bigIntegerValue.longValue();
                    }
                }
            } else {
                String stringValue = (value instanceof BytesRef) ? ((BytesRef) value).utf8ToString() : value.toString();
                Numbers.checkNumericStringLength(stringValue);
                try {
                    return Long.parseUnsignedLong(stringValue);
                } catch (NumberFormatException e) {
                    // try again in case a number was negative or contained decimal
                    Double.parseDouble(stringValue); // throws an exception if it is an improper number
                }
            }
            return null; // any other number: decimal or beyond the range of unsigned long
        }

        /**
         * Parses a lower term for a range query
         * @param value to parse
         * @param include whether a value should be included
         * @return parsed value to long considering include parameter
         *      0, if value is less than 0
         *      a value truncated to long, if value is in range [0, 18446744073709551615]
         *      null, if value is higher than the maximum allowed value for unsigned long
         *      throws an exception is value represents wrongly formatted number
         */
        static Long parseLowerRangeTerm(Object value, boolean include) {
            if ((value instanceof Long) || (value instanceof Integer) || (value instanceof Short) || (value instanceof Byte)) {
                long longValue = ((Number) value).longValue();
                if (longValue < 0) return 0L; // limit lowerTerm to min value for unsigned long: 0
                if (include == false) { // start from the next value
                    // for unsigned long, the next value for Long.MAX_VALUE is -9223372036854775808L
                    longValue = longValue == Long.MAX_VALUE ? Long.MIN_VALUE : ++longValue;
                }
                return longValue;
            }
            String stringValue = (value instanceof BytesRef) ? ((BytesRef) value).utf8ToString() : value.toString();
            final BigDecimal bigDecimalValue = Numbers.newBigDecimal(stringValue);  // throws an exception if it is an improper number
            if (bigDecimalValue.compareTo(BigDecimal.ZERO) < 0) {
                return 0L; // for values < 0, set lowerTerm to 0
            }
            int c = bigDecimalValue.compareTo(BIGDECIMAL_2_64_MINUS_ONE);
            if (c > 0 || (c == 0 && include == false)) {
                return null; // lowerTerm is beyond maximum value
            }
            long longValue = bigDecimalValue.longValue();
            boolean hasDecimal = (bigDecimalValue.scale() > 0 && bigDecimalValue.stripTrailingZeros().scale() > 0);
            if (include == false || hasDecimal) {
                ++longValue;
            }
            return longValue;
        }

        /**
         * Parses an upper term for a range query
         * @param value to parse
         * @param include whether a value should be included
         * @return parsed value to long considering include parameter
         *      null, if value is less that 0, as value is lower than the minimum allowed value for unsigned long
         *      a value truncated to long if value is in range [0, 18446744073709551615]
         *      -1 (unsigned long of 18446744073709551615) for values greater than 18446744073709551615
         *      throws an exception is value represents wrongly formatted number
         */
        static Long parseUpperRangeTerm(Object value, boolean include) {
            if ((value instanceof Long) || (value instanceof Integer) || (value instanceof Short) || (value instanceof Byte)) {
                long longValue = ((Number) value).longValue();
                if ((longValue < 0) || (longValue == 0 && include == false)) return null; // upperTerm is below minimum
                longValue = include ? longValue : --longValue;
                return longValue;
            }
            String stringValue = (value instanceof BytesRef) ? ((BytesRef) value).utf8ToString() : value.toString();
            final BigDecimal bigDecimalValue = Numbers.newBigDecimal(stringValue);  // throws an exception if it is an improper number
            int c = bigDecimalValue.compareTo(BigDecimal.ZERO);
            if (c < 0 || (c == 0 && include == false)) {
                return null; // upperTerm is below minimum
            }
            if (bigDecimalValue.compareTo(BIGDECIMAL_2_64_MINUS_ONE) > 0) {
                return -1L; // limit upperTerm to max value for unsigned long: 18446744073709551615
            }
            long longValue = bigDecimalValue.longValue();
            boolean hasDecimal = (bigDecimalValue.scale() > 0 && bigDecimalValue.stripTrailingZeros().scale() > 0);
            if (include == false && hasDecimal == false) {
                --longValue;
            }
            return longValue;
        }

        @Override
        public boolean isDimension() {
            return isDimension;
        }

        /**
         * If field is a time series metric field, returns its metric type
         * @return the metric type or null
         */
        public MetricType getMetricType() {
            return metricType;
        }
    }

    private final boolean isSourceSynthetic;
    private final boolean indexed;
    private final FieldMapper.DocValuesParameter.Values docValuesParameters;
    private final DocValuesFieldFactory dvFactory;
    private final boolean stored;
    private final Explicit<Boolean> ignoreMalformed;
    private final String nullValue;
    private final Long nullValueIndexed; // null value to use for indexing, represented as shifted to signed long range
    private final boolean dimension;
    // Only gates the columnar path; parseCreateField writes to routing fields that are a no-op when this is false.
    private final boolean writeDimensionRouting;
    private final IndexSettings indexSettings;
    private final String offsetsFieldName;

    private UnsignedLongFieldMapper(
        String simpleName,
        MappedFieldType mappedFieldType,
        BuilderParams builderParams,
        boolean isSourceSynthetic,
        Builder builder,
        String offsetsFieldName
    ) {
        super(simpleName, mappedFieldType, builderParams);
        this.isSourceSynthetic = isSourceSynthetic;
        this.indexed = builder.indexed.getValue();
        this.docValuesParameters = builder.docValuesParameters.getValue();
        this.dvFactory = new DocValuesFieldFactory(
            docValuesParameters.multiValue(),
            mappedFieldType.indexType().hasDocValuesSkipper(),
            builder.indexSettings.getIndexVersionCreated()
        );
        this.stored = builder.stored.getValue();
        this.ignoreMalformed = builder.ignoreMalformed.getValue();
        this.nullValue = builder.nullValue.getValue();
        if (nullValue == null) {
            this.nullValueIndexed = null;
        } else {
            long parsed = parseUnsignedLong(nullValue);
            this.nullValueIndexed = unsignedToSortableSignedLong(parsed);
        }
        this.dimension = builder.dimension.getValue();
        this.writeDimensionRouting = this.dimension
            && builder.indexSettings.getIndexRouting() instanceof IndexRouting.ExtractFromSource efs
            && efs.extractDimensionsWhileMapping();
        this.indexSettings = builder.indexSettings;
        this.offsetsFieldName = offsetsFieldName;
    }

    @Override
    public boolean ignoreMalformed() {
        return ignoreMalformed.value();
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
        // parseCreateField reads an empty string as null; unsigned_long has no coerce parameter to turn that off.
        return true;
    }

    // The field types that parseCreateField emits for a field with doc values.
    private static final IndexableFieldType LONG_FIELD_TYPE = new LongField("_sentinel", 0L, Field.Store.NO).fieldType();
    private static final IndexableFieldType SORTED_NUMERIC_DV_INDEXED_FIELD_TYPE = SortedNumericDocValuesField.indexedField("_sentinel", 0L)
        .fieldType();

    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        // Without doc values the row path also writes _field_names. A stored value is a string, which has no column counterpart.
        // ignore_malformed is not enforced by mapColumnBatch: a malformed value throws, and the chunk falls back to the row path.
        return docValuesParameters.enabled() && stored == false && dimensionAllowsColumnarParse(fieldType(), writeDimensionRouting);
    }

    @Override
    protected boolean shouldEnforceSingleValueBatch() {
        return docValuesParameters.multiValue() == false;
    }

    /** A {@code null} element is a value only when {@code null_value} replaces it. */
    @Override
    protected boolean nullCountsAsValueBatch() {
        return nullValue != null;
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
            case EscfColumnKind.LONG -> shiftedFromLongs(source, ctx.recycler());
            case EscfColumnKind.DOUBLE -> shiftedFromDoubles(source, ctx.recycler());
            case EscfColumnKind.STRING -> shiftedFromStrings(source, ctx.recycler(), false);
            case EscfColumnKind.UNION -> shiftedFromUnion(source, ctx.recycler());
            // The cursors of an ARRAY column return one value per element, so an array uses the loop of its element kind.
            case EscfColumnKind.ARRAY -> switch (source.leafValueKind()) {
                case EscfColumnKind.LONG -> shiftedFromLongs(source, ctx.recycler());
                case EscfColumnKind.DOUBLE -> shiftedFromDoubles(source, ctx.recycler());
                case EscfColumnKind.STRING -> shiftedFromStrings(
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
        ctx.addResource(outData);
        final String name = fieldType().name();
        final IndexableFieldType columnType;
        if (indexed) {
            columnType = LONG_FIELD_TYPE;
        } else if (fieldType().indexType().hasDocValuesSkipper()) {
            columnType = SORTED_NUMERIC_DV_INDEXED_FIELD_TYPE;
        } else {
            columnType = SortedNumericDocValuesField.TYPE;
        }
        ctx.addColumn(LuceneLongColumn.of(outData, name, columnType, LongColumn.NumericKind.LONG));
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

    private static EscfColumnData shiftedFromLongs(EscfColumn source, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = newLongColumn(recycler)) {
            final LongTupleCursor cursor = source.longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                builder.setLong(doc, unsignedToSortableSignedLong(unsignedFromLong(cursor.longValue())));
            }
            return builder.finish(source.docCount());
        }
    }

    private static EscfColumnData shiftedFromDoubles(EscfColumn source, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = newLongColumn(recycler)) {
            final LongTupleCursor cursor = source.longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                builder.setLong(doc, unsignedToSortableSignedLong(unsignedFromDouble(Double.longBitsToDouble(cursor.longValue()))));
            }
            return builder.finish(source.docCount());
        }
    }

    // The encoders write an integer above Long.MAX_VALUE as a string, so this is also the path for the upper half of the range.
    private EscfColumnData shiftedFromStrings(EscfColumn source, Recycler<BytesRef> recycler, boolean rejectDroppedValues) {
        try (EscfColumnBuilder builder = newLongColumn(recycler)) {
            // retainValues=false: each value is parsed inside the loop body, before the cursor advances.
            final ObjectTupleCursor<BytesRef> cursor = source.bytesRefCursor(false);
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                setFromString(builder, doc, cursor.value(), rejectDroppedValues);
            }
            return builder.finish(source.docCount());
        }
    }

    // A field that has more than one JSON value type in one batch, for example 1 and 18446744073709551615, is a UNION column.
    private EscfColumnData shiftedFromUnion(EscfColumn source, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = newLongColumn(recycler)) {
            final PresentDocIterator docs = source.presentDocs();
            for (int doc = docs.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = docs.nextDoc()) {
                final byte type = source.getTypeByte(doc);
                switch (type) {
                    case SourceValueType.LONG -> builder.setLong(
                        doc,
                        unsignedToSortableSignedLong(unsignedFromLong(source.getLongValue(doc)))
                    );
                    case SourceValueType.INT -> builder.setLong(
                        doc,
                        unsignedToSortableSignedLong(unsignedFromLong(source.getIntValue(doc)))
                    );
                    case SourceValueType.DOUBLE, SourceValueType.DOUBLE_TEXT -> builder.setLong(
                        doc,
                        unsignedToSortableSignedLong(unsignedFromDouble(source.getDoubleValue(doc)))
                    );
                    case SourceValueType.FLOAT -> builder.setLong(
                        doc,
                        unsignedToSortableSignedLong(unsignedFromDouble(source.getFloatValue(doc)))
                    );
                    case SourceValueType.STRING -> setFromString(builder, doc, source.getBinaryValue(doc), false);
                    // A scalar null records no offsets slot on the row path, so it is absent unless null_value replaces it.
                    case SourceValueType.NULL -> {
                        if (nullValueIndexed != null) {
                            builder.setLong(doc, nullValueIndexed);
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
        if (value.length == 0) {
            // An empty string is a null on the row path.
            if (nullValueIndexed != null) {
                builder.setLong(doc, nullValueIndexed);
            } else if (rejectDroppedValues) {
                throw new UnsupportedOperationException(
                    Strings.format("mapColumnBatch: an empty string in an array of field [%s] records a null offsets slot", fullPath())
                );
            }
            // else leave absent: no slot written, validity bit stays clear
            return;
        }
        builder.setLong(doc, unsignedToSortableSignedLong(unsignedFromString(value.utf8ToString())));
    }

    private static EscfColumnBuilder newLongColumn(Recycler<BytesRef> recycler) {
        EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler);
        builder.lockScalar(EscfColumnKind.LONG);
        return builder;
    }

    @Override
    public UnsignedLongFieldType fieldType() {
        return (UnsignedLongFieldType) super.fieldType();
    }

    @Override
    public String getOffsetFieldName() {
        return offsetsFieldName;
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        XContentParser parser = context.parser();
        Long numericValue;
        if (parser.currentToken() == XContentParser.Token.VALUE_NULL) {
            numericValue = null;
        } else if (parser.currentToken() == XContentParser.Token.VALUE_STRING && parser.textLength() == 0) {
            numericValue = null;
        } else {
            try {
                if (parser.currentToken() == XContentParser.Token.VALUE_NUMBER) {
                    numericValue = parseUnsignedLong(parser.numberValue());
                } else {
                    numericValue = parseUnsignedLong(parser.text());
                }
            } catch (IllegalArgumentException e) {
                if (ignoreMalformed.value() && parser.currentToken().isValue()) {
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
        }
        boolean isNullValue = false;
        if (numericValue == null) {
            numericValue = nullValueIndexed;
            isNullValue = true;
        } else {
            numericValue = unsignedToSortableSignedLong(numericValue);
        }

        if (dimension && numericValue != null) {
            context.getRoutingFields().addUnsignedLong(fieldType().name(), numericValue);
        }

        if (numericValue != null) {
            if (indexed && docValuesParameters.enabled()) {
                context.doc().add(new LongField(fieldType().name(), numericValue, Field.Store.NO));
            } else if (docValuesParameters.enabled()) {
                dvFactory.addNumericField(context.doc(), fieldType().name(), numericValue);
            } else if (indexed) {
                context.doc().add(new LongPoint(fieldType().name(), numericValue));
            }
            if (stored) {
                // for stored field, keeping original unsigned_long value in the String form
                String storedValued = isNullValue ? nullValue : Long.toUnsignedString(unsignedToSortableSignedLong(numericValue));
                context.doc().add(new StoredField(fieldType().name(), storedValued));
            }

            if (docValuesParameters.enabled() == false && (stored || indexed)) {
                context.addToFieldNames(fieldType().name());
            }
        }

        if (FieldArrayContext.shouldRecordOffsets(context, offsetsFieldName, docValuesParameters.multiValue())) {
            if (numericValue != null) {
                context.getOffSetContext().recordOffset(offsetsFieldName, numericValue, OFFSETS_FALLBACK);
            } else {
                context.getOffSetContext().recordNull(context, offsetsFieldName, OFFSETS_FALLBACK);
            }
        }
    }

    /**
     * Parse object to unsigned long
     * @param value must represent an unsigned long in rage [0;18446744073709551615] or an exception will be thrown
     */
    private static long parseUnsignedLong(Object value) {
        if (value instanceof Number) {
            if ((value instanceof Long) || (value instanceof Integer) || (value instanceof Short) || (value instanceof Byte)) {
                return unsignedFromLong(((Number) value).longValue());
            } else if (value instanceof Double doubleValue) {
                return unsignedFromDouble(doubleValue);
            } else if (value instanceof Float floatValue) {
                // Not widened to a double, so that the message shows the float as it was sent.
                if (hasDecimalPart(floatValue)) {
                    throw new IllegalArgumentException("Value \"" + value + "\" has a decimal part");
                }
                return unsignedFromLong(floatValue.longValue());
            } else if (value instanceof BigInteger bigIntegerValue) {
                if (bigIntegerValue.compareTo(BIGINTEGER_2_64_MINUS_ONE) > 0 || bigIntegerValue.compareTo(BigInteger.ZERO) < 0) {
                    throw new IllegalArgumentException("Value [" + bigIntegerValue + "] is out of range for unsigned long");
                }
                return bigIntegerValue.longValue();
            } else if (value instanceof BigDecimal) {
                return parseUnsignedLong(((BigDecimal) value).toBigIntegerExact());
            }
            // throw exception for all other numeric types with decimal parts
            throw new IllegalArgumentException("For input string: [" + value + "].");
        } else {
            return unsignedFromString((value instanceof BytesRef) ? ((BytesRef) value).utf8ToString() : value.toString());
        }
    }

    // The primitive parts of parseUnsignedLong(Object), which the columnar path calls without boxing.

    private static long unsignedFromLong(long value) {
        if (value < 0) {
            throw new IllegalArgumentException("Value [" + value + "] is out of range for unsigned long.");
        }
        return value;
    }

    private static long unsignedFromDouble(double value) {
        if (hasDecimalPart(value)) {
            throw new IllegalArgumentException("Value \"" + value + "\" has a decimal part");
        }
        // The cast saturates as Double#longValue does.
        return unsignedFromLong((long) value);
    }

    private static boolean hasDecimalPart(double value) {
        return Double.compare(value, Math.floor(value)) != 0;
    }

    private static long unsignedFromString(String stringValue) {
        try {
            return Long.parseUnsignedLong(stringValue);
        } catch (NumberFormatException ignored) {
            final BigInteger bigInteger;
            try {
                final BigDecimal bigDecimal = Numbers.newBigDecimal(stringValue);
                bigInteger = bigDecimal.toBigIntegerExact();
            } catch (ArithmeticException e) {
                throw new IllegalArgumentException("Value \"" + stringValue + "\" has a decimal part");
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("For input string: \"" + stringValue + "\"");
            }
            return parseUnsignedLong(bigInteger);
        }
    }

    /**
     * Convert an unsigned long to the signed long by subtract 2^63 from it
     * @param value – unsigned long value in the range [0; 2^64-1], values greater than 2^63-1 are negative
     * @return signed long value in the range [-2^63; 2^63-1]
     */
    private static long unsignedToSortableSignedLong(long value) {
        // subtracting 2^63 or 10000000 00000000 00000000 00000000 00000000 00000000 00000000 00000000
        // equivalent to flipping the first bit
        return value ^ MASK_2_63;
    }

    /**
     * Convert a signed long to unsigned by adding 2^63 to it
     * @param value – signed long value in the range [-2^63; 2^63-1]
     * @return unsigned long value in the range [0; 2^64-1],  values greater then 2^63-1 are negative
     */
    protected static long sortableSignedLongToUnsigned(long value) {
        // adding 2^63 or 10000000 00000000 00000000 00000000 00000000 00000000 00000000 00000000
        // equivalent to flipping the first bit
        return value ^ MASK_2_63;
    }

    @Override
    public void doValidate(MappingLookup lookup) {
        if (dimension && null != lookup.nestedLookup().getNestedParent(fullPath())) {
            throw new IllegalArgumentException(
                TimeSeriesParams.TIME_SERIES_DIMENSION_PARAM + " can't be configured in nested field [" + fullPath() + "]"
            );
        }
    }

    private SourceLoader.SyntheticFieldLoader docValuesSyntheticFieldLoader() {
        if (offsetsFieldName != null) {
            var layers = new ArrayList<CompositeSyntheticFieldLoader.Layer>(2);
            layers.add(
                new SortedNumericWithOffsetsDocValuesSyntheticFieldLoaderLayer(
                    fullPath(),
                    offsetsFieldName,
                    (b, value) -> b.value(DocValueFormat.UNSIGNED_LONG_SHIFTED.format(value))
                )
            );
            CompositeSyntheticFieldLoader.addFallbackLayers(layers, this, indexSettings);
            return new CompositeSyntheticFieldLoader(leafName(), fullPath(), layers);
        } else {
            var layers = new ArrayList<CompositeSyntheticFieldLoader.Layer>(2);
            layers.add(
                new SortedNumericDocValuesSyntheticFieldLoaderLayer(
                    fullPath(),
                    (b, value) -> b.value(DocValueFormat.UNSIGNED_LONG_SHIFTED.format(value))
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
}
