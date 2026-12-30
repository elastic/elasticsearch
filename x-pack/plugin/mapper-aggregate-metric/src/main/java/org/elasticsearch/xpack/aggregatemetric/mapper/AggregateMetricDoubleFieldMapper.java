/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.aggregatemetric.mapper;

import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.time.DateMathParser;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnCursor;
import org.elasticsearch.escf.EscfNumbers;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.ScriptDocValues;
import org.elasticsearch.index.fielddata.ScriptDocValues.DoublesSupplier;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.fielddata.SortedNumericDoubleValues;
import org.elasticsearch.index.mapper.BatchMappingContext;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.CompositeSyntheticFieldLoader;
import org.elasticsearch.index.mapper.DocumentParserContext;
import org.elasticsearch.index.mapper.FallbackPostMapper;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.SimpleMappedFieldType;
import org.elasticsearch.index.mapper.SortedNumericDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.SourceValueFetcher;
import org.elasticsearch.index.mapper.SubFieldPath;
import org.elasticsearch.index.mapper.TextSearchInfo;
import org.elasticsearch.index.mapper.TimeSeriesParams;
import org.elasticsearch.index.mapper.TimeSeriesParams.MetricType;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.docvalues.DoublesBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.IntsBlockLoader;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.script.ScriptCompiler;
import org.elasticsearch.script.field.DelegateDocValuesField;
import org.elasticsearch.script.field.DocValuesScriptFieldFactory;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.MultiValueMode;
import org.elasticsearch.search.sort.BucketedSort;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.xcontent.CopyingXContentParser;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentSubParser;
import org.elasticsearch.xpack.aggregatemetric.aggregations.support.AggregateMetricsValuesSourceType;
import org.elasticsearch.xpack.aggregatemetric.fielddata.IndexAggregateMetricDoubleFieldData;
import org.elasticsearch.xpack.aggregatemetric.fielddata.LeafAggregateMetricDoubleFieldData;

import java.io.IOException;
import java.time.ZoneId;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.elasticsearch.common.xcontent.XContentParserUtils.ensureExpectedToken;

/** A {@link FieldMapper} for a field containing aggregate metrics such as min/max/value_count etc. */
public class AggregateMetricDoubleFieldMapper extends FieldMapper {

    private static final DeprecationLogger DEPRECATION_LOGGER = DeprecationLogger.getLogger(AggregateMetricDoubleFieldMapper.class);

    public static final String CONTENT_TYPE = "aggregate_metric_double";
    public static final String SUBFIELD_SEPARATOR = ".";

    /**
     * Return the name of a subfield of an aggregate metric field
     *
     * @param fieldName the name of the aggregate metric field
     * @param metric    the metric type the subfield corresponds to
     * @return the name of the subfield
     */
    public static String subfieldName(String fieldName, Metric metric) {
        return fieldName + AggregateMetricDoubleFieldMapper.SUBFIELD_SEPARATOR + metric.name();
    }

    /**
     * Mapping field names
     */
    public static class Names {
        public static final String IGNORE_MALFORMED = "ignore_malformed";
        public static final String METRICS = "metrics";
        public static final String DEFAULT_METRIC = "default_metric";
    }

    /**
     * Enum of aggregate metrics supported by this field mapper
     */
    public enum Metric {
        min,
        max,
        sum,
        value_count
    }

    public static class Defaults {
        public static final EnumSet<Metric> METRICS = EnumSet.noneOf(Metric.class);
    }

    public static final class Builder extends FieldMapper.Builder {

        private final Parameter<Map<String, String>> meta = Parameter.metaParam();

        private final Parameter<Boolean> ignoreMalformed;

        private final Parameter<EnumSet<Metric>> metrics = new Parameter<>(Names.METRICS, false, () -> Defaults.METRICS, (n, c, o) -> {
            @SuppressWarnings("unchecked")
            List<String> metricsList = (List<String>) o;
            EnumSet<Metric> parsedMetrics = EnumSet.noneOf(Metric.class);
            for (String s : metricsList) {
                try {
                    Metric m = Metric.valueOf(s);
                    parsedMetrics.add(m);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Metric [" + s + "] is not supported.", e);
                }
            }
            return parsedMetrics;
        }, XContentBuilder::enumSet, Objects::toString).addValidator(v -> {
            if (v == null || v.isEmpty()) {
                throw new IllegalArgumentException("Property [" + Names.METRICS + "] is required for field [" + leafName() + "].");
            }
        });

        /**
         * Parameter that marks this field as a time series metric defining its time series metric type.
         * For {@link AggregateMetricDoubleFieldMapper} fields gauge, counter and summary metric types are
         * supported.
         */
        private final Parameter<MetricType> timeSeriesMetric;

        /**
         * Set the default metric so that query operations are delegated to it.
         */
        private final Parameter<Metric> defaultMetric = new Parameter<>(Names.DEFAULT_METRIC, false, () -> null, (n, c, o) -> {
            try {
                // For testing, now that the default metric is optional,
                // it's possible to get the `null` value in tests and this throws an NPE.
                if (o == null) {
                    return null;
                }
                return Metric.valueOf(o.toString());
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Metric [" + o + "] is not supported.", e);
            }
        }, XContentBuilder::field, Objects::toString).deprecated().acceptsNull();

        private final IndexSettings indexSettings;

        public Builder(String name, IndexSettings indexSettings) {
            super(name);
            this.ignoreMalformed = Parameter.boolParam(
                Names.IGNORE_MALFORMED,
                true,
                IGNORE_MALFORMED_SETTING.get(indexSettings.getSettings())
            );

            this.timeSeriesMetric = TimeSeriesParams.metricParam(MetricType.GAUGE);
            this.indexSettings = indexSettings;
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] { ignoreMalformed, metrics, defaultMetric, meta, timeSeriesMetric };
        }

        public Builder metric(MetricType metric) {
            this.timeSeriesMetric.setValue(metric);
            return this;
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        @Override
        public AggregateMetricDoubleFieldMapper build(MapperBuilderContext context) {
            if (multiFieldsBuilder.hasMultiFields()) {
                DEPRECATION_LOGGER.warn(
                    DeprecationCategory.MAPPINGS,
                    CONTENT_TYPE + "_multifields",
                    "Adding multifields to [" + CONTENT_TYPE + "] mappers has no effect and will be forbidden in future"
                );
            }

            EnumMap<Metric, NumberFieldMapper> metricMappers = new EnumMap<>(Metric.class);
            // Instantiate one NumberFieldMapper instance for each metric
            for (Metric m : this.metrics.getValue()) {
                String fieldName = subfieldName(leafName(), m);
                NumberFieldMapper.Builder builder;

                if (m == Metric.value_count) {
                    // value_count metric can only be an integer and not a double
                    builder = new NumberFieldMapper.Builder(
                        fieldName,
                        NumberFieldMapper.NumberType.INTEGER,
                        ScriptCompiler.NONE,
                        indexSettings
                    ).allowMultipleValues(false).ignoreMalformed(false).coerce(false);
                    if (indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.AGG_METRIC_DOUBLE_REMOVE_POINTS)) {
                        builder.index(false);
                    }
                } else {
                    builder = new NumberFieldMapper.Builder(
                        fieldName,
                        NumberFieldMapper.NumberType.DOUBLE,
                        ScriptCompiler.NONE,
                        indexSettings
                    ).allowMultipleValues(false).ignoreMalformed(false).coerce(true);
                    if (indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.AGG_METRIC_DOUBLE_REMOVE_POINTS)) {
                        builder.index(false);
                    }
                }
                NumberFieldMapper fieldMapper = builder.build(context);
                metricMappers.put(m, fieldMapper);
            }

            EnumMap<Metric, NumberFieldMapper.NumberFieldType> metricFields = metricMappers.entrySet()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().fieldType(), (l, r) -> {
                    throw new IllegalArgumentException("Duplicate keys " + l + "and " + r + ".");
                }, () -> new EnumMap<>(Metric.class)));

            AggregateMetricDoubleFieldType metricFieldType = new AggregateMetricDoubleFieldType(
                context.buildFullName(leafName()),
                timeSeriesMetric.getValue(),
                metricFields,
                meta.getValue()
            );

            return new AggregateMetricDoubleFieldMapper(leafName(), metricFieldType, metricMappers, builderParams(this, context), this);
        }
    }

    public static final FieldMapper.TypeParser PARSER = new TypeParser(
        (n, c) -> new Builder(n, c.getIndexSettings()),
        notInMultiFields(CONTENT_TYPE)
    );

    public static final class AggregateMetricDoubleFieldType extends SimpleMappedFieldType {
        private final EnumMap<Metric, NumberFieldMapper.NumberFieldType> metricFields;
        // If there is only one metric configured for this field, we delegate to the field.
        private final Metric singleMetric;
        private final MetricType metricType;

        public AggregateMetricDoubleFieldType(
            String name,
            MetricType metricType,
            EnumMap<Metric, NumberFieldMapper.NumberFieldType> metricFields,
            Map<String, String> meta
        ) {
            super(
                name,
                // If it contains a single metric, we use the index type of that metric, otherwise we default to doc values only
                metricFields.size() == 1 ? metricFields.values().iterator().next().indexType() : IndexType.docValuesOnly(),
                false,
                meta
            );
            this.metricType = metricType;
            this.metricFields = metricFields;
            this.singleMetric = metricFields.size() == 1 ? metricFields.keySet().iterator().next() : null;
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public TextSearchInfo getTextSearchInfo() {
            return TextSearchInfo.SIMPLE_MATCH_WITHOUT_TERMS;
        }

        public Map<Metric, NumberFieldMapper.NumberFieldType> getMetricFields() {
            return Collections.unmodifiableMap(metricFields);
        }

        @Override
        public boolean mayExistInIndex(SearchExecutionContext context) {
            assert metricFields.isEmpty() == false : "aggregate metric double should have at least one metric defined";
            return metricFields.values().iterator().next().mayExistInIndex(context);
        }

        @Override
        public Query existsQuery(SearchExecutionContext context) {
            assert metricFields.isEmpty() == false : "aggregate metric double should have at least one metric defined";
            return metricFields.values().iterator().next().existsQuery(context);
        }

        @Override
        public Query termQuery(Object value, SearchExecutionContext context) {
            if (value == null) {
                throw new IllegalArgumentException("Cannot search for null.");
            }
            if (singleMetric != null) {
                return metricFields.get(singleMetric).termQuery(value, context);
            }
            if (metricFields.containsKey(Metric.sum) && metricFields.containsKey(Metric.value_count)) {
                return AggregateMetricAverageScript.doubleTermQuery(name(), value, context.lookup());
            }
            return Queries.NO_DOCS_INSTANCE;
        }

        @Override
        public Query termsQuery(Collection<?> values, SearchExecutionContext context) {
            if (values.isEmpty()) {
                return Queries.ALL_DOCS_INSTANCE;
            }
            if (singleMetric != null) {
                return metricFields.get(singleMetric).termsQuery(values, context);
            }
            if (metricFields.containsKey(Metric.sum) && metricFields.containsKey(Metric.value_count)) {
                return AggregateMetricAverageScript.doubleTermsQuery(name(), values, context.lookup());
            }
            return Queries.NO_DOCS_INSTANCE;
        }

        @Override
        public Query rangeQuery(
            Object lowerTerm,
            Object upperTerm,
            boolean includeLower,
            boolean includeUpper,
            SearchExecutionContext context
        ) {
            if (singleMetric != null) {
                return metricFields.get(singleMetric).rangeQuery(lowerTerm, upperTerm, includeLower, includeUpper, context);
            }
            if (metricFields.containsKey(Metric.sum) && metricFields.containsKey(Metric.value_count)) {
                return AggregateMetricAverageScript.doubleRangeQuery(
                    name(),
                    lowerTerm,
                    upperTerm,
                    includeLower,
                    includeUpper,
                    context.lookup()
                );
            }
            return Queries.NO_DOCS_INSTANCE;
        }

        @Override
        public DocValueFormat docValueFormat(String format, ZoneId timeZone) {
            checkNoTimeZone(timeZone);
            if (format == null) {
                return DocValueFormat.RAW;
            }
            return new DocValueFormat.Decimal(format);
        }

        @Override
        public Relation isFieldWithinQuery(
            IndexReader reader,
            Object from,
            Object to,
            boolean includeLower,
            boolean includeUpper,
            ZoneId timeZone,
            DateMathParser dateMathParser,
            QueryRewriteContext context
        ) throws IOException {
            if (singleMetric != null) {
                return metricFields.get(singleMetric)
                    .isFieldWithinQuery(reader, from, to, includeLower, includeUpper, timeZone, dateMathParser, context);
            }
            return super.isFieldWithinQuery(reader, from, to, includeLower, includeUpper, timeZone, dateMathParser, context);
        }

        @Override
        public boolean isAggregatable() {
            return true;
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            return (cache, breakerService) -> new IndexAggregateMetricDoubleFieldData(
                name(),
                AggregateMetricsValuesSourceType.AGGREGATE_METRIC
            ) {
                @Override
                public LeafAggregateMetricDoubleFieldData load(LeafReaderContext context) {
                    return new LeafAggregateMetricDoubleFieldData() {
                        @Override
                        public SortedNumericDoubleValues getAggregateMetricValues(final Metric metric) {
                            try {
                                SortedNumericDocValues values = DocValues.getSortedNumeric(
                                    context.reader(),
                                    subfieldName(getFieldName(), metric)
                                );
                                NumericDocValues singleton = DocValues.unwrapSingleton(values);
                                if (singleton != null) {
                                    return new SortedNumericDoubleValues(true, singleton) {
                                        @Override
                                        public int docValueCount() {
                                            return 1;
                                        }

                                        @Override
                                        public boolean advanceExact(int doc) throws IOException {
                                            return singleton.advanceExact(doc);
                                        }

                                        @Override
                                        public double nextValue() throws IOException {
                                            long v = singleton.longValue();
                                            if (metric == Metric.value_count) {
                                                // Only value_count metrics are encoded as integers
                                                return v;
                                            } else {
                                                // All other metrics are encoded as doubles
                                                return NumericUtils.sortableLongToDouble(v);
                                            }
                                        }
                                    };
                                }
                                return new SortedNumericDoubleValues(false, values) {

                                    @Override
                                    public int docValueCount() {
                                        return values.docValueCount();
                                    }

                                    @Override
                                    public boolean advanceExact(int doc) throws IOException {
                                        return values.advanceExact(doc);
                                    }

                                    @Override
                                    public double nextValue() throws IOException {
                                        long v = values.nextValue();
                                        if (metric == Metric.value_count) {
                                            // Only value_count metrics are encoded as integers
                                            return v;
                                        } else {
                                            // All other metrics are encoded as doubles
                                            return NumericUtils.sortableLongToDouble(v);
                                        }
                                    }
                                };
                            } catch (IOException e) {
                                throw new IllegalStateException("Cannot load doc values", e);
                            }
                        }

                        @Override
                        public SortedNumericDoubleValues getAggregateMetricValues() {
                            if (singleMetric != null) {
                                return getAggregateMetricValues(singleMetric);
                            }
                            try {
                                final SortedNumericDocValues sumValues = DocValues.getSortedNumeric(
                                    context.reader(),
                                    subfieldName(getFieldName(), Metric.sum)
                                );
                                final SortedNumericDocValues countValues = DocValues.getSortedNumeric(
                                    context.reader(),
                                    subfieldName(getFieldName(), Metric.value_count)
                                );
                                NumericDocValues singletonCount = DocValues.unwrapSingleton(countValues);
                                NumericDocValues singletonSum = singletonCount == null ? null : DocValues.unwrapSingleton(sumValues);
                                if (singletonCount != null) {
                                    return new SortedNumericDoubleValues(true, new DocIdSetIterator() {
                                        @Override
                                        public int docID() {
                                            return singletonCount.docID();
                                        }

                                        @Override
                                        public int nextDoc() throws IOException {
                                            singletonCount.nextDoc();
                                            return singletonSum.nextDoc();
                                        }

                                        @Override
                                        public int advance(int target) throws IOException {
                                            singletonCount.advance(target);
                                            return singletonSum.advance(target);
                                        }

                                        @Override
                                        public long cost() {
                                            return singletonCount.cost() + singletonSum.cost();
                                        }
                                    }) {

                                        @Override
                                        public boolean advanceExact(int doc) throws IOException {
                                            return singletonSum.advanceExact(doc) && singletonCount.advanceExact(doc);
                                        }

                                        @Override
                                        public int docValueCount() {
                                            return 1;
                                        }

                                        @Override
                                        public double nextValue() throws IOException {
                                            double sum = NumericUtils.sortableLongToDouble(singletonSum.longValue());
                                            long count = singletonCount.longValue();
                                            return count == 0 ? Double.NaN : sum / count;
                                        }
                                    };
                                }

                                return new SortedNumericDoubleValues(new DocIdSetIterator() {
                                    @Override
                                    public int docID() {
                                        return countValues.docID();
                                    }

                                    @Override
                                    public int nextDoc() throws IOException {
                                        countValues.nextDoc();
                                        return sumValues.nextDoc();
                                    }

                                    @Override
                                    public int advance(int target) throws IOException {
                                        countValues.advance(target);
                                        return sumValues.advance(target);
                                    }

                                    @Override
                                    public long cost() {
                                        return countValues.cost() + sumValues.cost();
                                    }
                                }) {
                                    @Override
                                    public int docValueCount() {
                                        assert countValues.docValueCount() == sumValues.docValueCount()
                                            : "docValueCount mismatch between sum and count values";
                                        return countValues.docValueCount();
                                    }

                                    @Override
                                    public boolean advanceExact(int doc) throws IOException {
                                        return sumValues.advanceExact(doc) && countValues.advanceExact(doc);
                                    }

                                    @Override
                                    public double nextValue() throws IOException {
                                        double sum = NumericUtils.sortableLongToDouble(sumValues.nextValue());
                                        long count = countValues.nextValue();
                                        return count == 0 ? Double.NaN : sum / count;
                                    }
                                };
                            } catch (IOException e) {
                                throw new IllegalStateException("Cannot load doc values", e);
                            }
                        }

                        @Override
                        public DocValuesScriptFieldFactory getScriptFieldFactory(String name) {
                            // getAggregateMetricValues returns all metric as doubles, including `value_count`
                            return new DelegateDocValuesField(
                                new ScriptDocValues.Doubles(new DoublesSupplier(getAggregateMetricValues())),
                                name
                            );
                        }

                        @Override
                        public SortableBinaryDocValues getBytesValues() {
                            throw new UnsupportedOperationException(
                                "String representation of doc values " + "for [" + CONTENT_TYPE + "] fields is not supported"
                            );
                        }

                        @Override
                        public long ramBytesUsed() {
                            return 0; // Unknown
                        }

                    };
                }

                @Override
                public LeafAggregateMetricDoubleFieldData loadDirect(LeafReaderContext context) {
                    return load(context);
                }

                @Override
                public SortField sortField(
                    Object missingValue,
                    MultiValueMode sortMode,
                    XFieldComparatorSource.Nested nested,
                    boolean reverse
                ) {
                    if (singleMetric != null) {
                        return new SortedNumericSortField(subfieldName(name(), singleMetric), SortField.Type.DOUBLE, reverse);
                    }
                    if (metricFields.containsKey(Metric.sum) && metricFields.containsKey(Metric.value_count)) {
                        return AggregateMetricAverageScript.sortField(
                            fieldName,
                            missingValue,
                            sortMode,
                            nested,
                            reverse,
                            ctx -> load(ctx).getAggregateMetricValues()
                        );
                    }
                    throw new IllegalArgumentException(
                        "Sorting by field ["
                            + name()
                            + "] of type ["
                            + CONTENT_TYPE
                            + "] is not supported unless it has configured a single metric or the ["
                            + Metric.sum
                            + ", "
                            + Metric.value_count
                            + "] metrics"
                    );
                }

                @Override
                public BucketedSort newBucketedSort(
                    BigArrays bigArrays,
                    Object missingValue,
                    MultiValueMode sortMode,
                    XFieldComparatorSource.Nested nested,
                    SortOrder sortOrder,
                    DocValueFormat format,
                    int bucketSize,
                    BucketedSort.ExtraData extra
                ) {
                    throw new IllegalArgumentException("Can't sort on the [" + CONTENT_TYPE + "] field");
                }
            };
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            return SourceValueFetcher.identity(name(), context, format);
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            BlockLoaderFunctionConfig cfg = blContext.blockLoaderFunctionConfig();
            if (cfg != null) {
                return switch (cfg.function()) {
                    // After an AggregateMetricDoubleBlock is loaded, we do not have anymore the single metric
                    // information, this is why in the context of ES|QL we always default to average.
                    case AMD_DEFAULT -> new AggregateMetricDoubleBlockLoader.AvgBlockLoader(metricFields, blContext.warnings());
                    case AMD_COUNT -> getIndividualBlockLoader(Metric.value_count);
                    case AMD_MAX -> getIndividualBlockLoader(Metric.max);
                    case AMD_MIN -> getIndividualBlockLoader(Metric.min);
                    case AMD_SUM -> getIndividualBlockLoader(Metric.sum);
                    default -> new AggregateMetricDoubleBlockLoader(metricFields);
                };
            }
            return new AggregateMetricDoubleBlockLoader(metricFields);
        }

        private BlockLoader getIndividualBlockLoader(Metric metric) {
            if (metricFields.containsKey(metric) == false) {
                return ConstantNull.INSTANCE;
            }
            if (metric == Metric.value_count) {
                return new IntsBlockLoader(metricFields.get(Metric.value_count).name());
            }
            return new DoublesBlockLoader(metricFields.get(metric).name(), NumericUtils::sortableLongToDouble);
        }

        @Override
        public boolean supportsBlockLoaderConfig(BlockLoaderFunctionConfig config, FieldExtractPreference preference) {
            return switch (config.function()) {
                case AMD_MIN, AMD_MAX, AMD_SUM, AMD_COUNT, AMD_DEFAULT -> true;
                default -> false;
            };
        }

        /**
         * If field is a time series metric field, returns its metric type
         * @return the metric type or null
         */
        public MetricType getMetricType() {
            return metricType;
        }
    }

    private final EnumMap<Metric, NumberFieldMapper> metricFieldMappers;

    private final boolean ignoreMalformed;

    /** A set of metrics supported */
    private final EnumSet<Metric> metrics;

    /** The metric each relative path of the batch path stands for: one per supported metric, named as the metric. */
    private final Map<SubFieldPath, Metric> metricsByPath;

    /** Deprecated, we default to average or the single metric, if there is only one configured */
    @Deprecated(since = "9.4.0", forRemoval = true)

    private final IndexSettings indexSettings;

    private AggregateMetricDoubleFieldMapper(
        String simpleName,
        MappedFieldType mappedFieldType,
        EnumMap<Metric, NumberFieldMapper> metricFieldMappers,
        BuilderParams builderParams,
        Builder builder
    ) {
        super(simpleName, mappedFieldType, builderParams);
        this.ignoreMalformed = builder.ignoreMalformed.getValue();
        this.metrics = builder.metrics.getValue();
        this.metricsByPath = metrics.stream().collect(Collectors.toUnmodifiableMap(m -> SubFieldPath.of(m.name()), m -> m));
        this.metricFieldMappers = metricFieldMappers;
        this.indexSettings = builder.indexSettings;
    }

    @Override
    public boolean ignoreMalformed() {
        return ignoreMalformed;
    }

    @Override
    public AggregateMetricDoubleFieldType fieldType() {
        return (AggregateMetricDoubleFieldType) super.fieldType();
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    @Override
    public Iterator<Mapper> iterator() {
        return Collections.emptyIterator();
    }

    @Override
    protected boolean supportsParsingObject() {
        return true;
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        context.path().add(leafName());
        XContentParser.Token token;
        XContentSubParser subParser = null;
        EnumMap<Metric, Number> metricsParsed = new EnumMap<>(Metric.class);
        // Preserves the content of the field in order to be able to construct synthetic source
        // if field value is malformed.
        XContentBuilder malformedDataForSyntheticSource = null;

        try {
            token = context.parser().currentToken();
            if (token == XContentParser.Token.VALUE_NULL) {
                context.path().remove();
                return;
            }
            ensureExpectedToken(XContentParser.Token.START_OBJECT, token, context.parser());
            if (context.mappingLookup().isSourceSynthetic() && ignoreMalformed) {
                var copyingParser = new CopyingXContentParser(context.parser());
                malformedDataForSyntheticSource = copyingParser.getBuilder();
                subParser = new XContentSubParser(copyingParser);
            } else {
                subParser = new XContentSubParser(context.parser());
            }
            token = subParser.nextToken();
            while (token != XContentParser.Token.END_OBJECT) {
                // should be an object sub-field with name a metric name
                ensureExpectedToken(XContentParser.Token.FIELD_NAME, token, subParser);
                String fieldName = subParser.currentName();
                Metric metric = Metric.valueOf(fieldName);

                if (metrics.contains(metric) == false) {
                    throw new IllegalArgumentException(
                        "Aggregate metric [" + metric + "] does not exist in the mapping of field [" + mappedFieldType.name() + "]"
                    );
                }

                token = subParser.nextToken();
                // Make sure that the value is a number. Probably this will change when
                // new aggregate metric types are added (histogram, cardinality etc)
                ensureExpectedToken(XContentParser.Token.VALUE_NUMBER, token, subParser);
                NumberFieldMapper delegateFieldMapper = metricFieldMappers.get(metric);
                // Delegate parsing the field to a numeric field mapper
                try {
                    Number metricValue = delegateFieldMapper.value(context.parser());
                    metricsParsed.put(metric, metricValue);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("failed to parse [" + metric.name() + "] sub field: " + e.getMessage(), e);
                }
                token = subParser.nextToken();
            }

            // check max value must bigger then min value
            Number min = metricsParsed.get(Metric.min);
            Number max = metricsParsed.get(Metric.max);
            if (max != null && min != null && max.doubleValue() < min.doubleValue()) {
                throw new IllegalArgumentException(
                    "Aggregate metric field [" + mappedFieldType.name() + "] max value cannot be smaller than min value"
                );
            }
            Number valueCount = metricsParsed.get(Metric.value_count);
            if (valueCount != null && valueCount.intValue() < 0) {
                throw new IllegalArgumentException(
                    "Aggregate metric [" + Metric.value_count + "] of field [" + mappedFieldType.name() + "] cannot be a negative number"
                );
            }

            // Check if all metrics have been parsed.
            if (metricsParsed.size() != metrics.size()) {
                throw new IllegalArgumentException(
                    "Aggregate metric field [" + mappedFieldType.name() + "] must contain all metrics " + metrics
                );
            }
            // Check that there aren't any duplicates already parsed
            for (Metric m : metricsParsed.keySet()) {
                NumberFieldMapper delegateFieldMapper = metricFieldMappers.get(m);
                if (context.doc().getByKey(delegateFieldMapper.fieldType().name()) != null) {
                    throw new IllegalArgumentException(
                        "Field ["
                            + fullPath()
                            + "] of type ["
                            + typeName()
                            + "] does not support indexing multiple values for the same field in the same document"
                    );
                }
            }
        } catch (Exception e) {
            if (ignoreMalformed) {
                if (subParser != null) {
                    // close the subParser, so we advance to the end of the object
                    subParser.close();
                } else {
                    if (context.mappingLookup().isSourceSynthetic()) {
                        // There is a malformed value, but it is not an object (since subParser is null).
                        // So we just need to copy this single value.
                        malformedDataForSyntheticSource = XContentBuilder.builder(context.parser().contentType().xContent())
                            .copyCurrentStructure(context.parser());
                    }
                }

                if (malformedDataForSyntheticSource != null) {
                    FallbackPostMapper.capture(context, fullPath(), FallbackPostMapper.Reason.MALFORMED, malformedDataForSyntheticSource);
                }

                context.addIgnoredField(fullPath());
                context.path().remove();
                return;
            }
            // Rethrow exception as is. It is going to be caught and nested in a MapperParsingException
            // by its FieldMapper#parse()
            throw e;
        }

        for (Map.Entry<Metric, Number> parsed : metricsParsed.entrySet()) {
            NumberFieldMapper delegateFieldMapper = metricFieldMappers.get(parsed.getKey());
            delegateFieldMapper.indexValue(context, parsed.getValue());
        }
        context.path().remove();
    }

    /** The encoder explodes the metrics object into one leaf per metric below the field, such as {@code <field>.min}. */
    @Override
    public ColumnGroup resolvesColumnGroup() {
        return ColumnGroup.SINGLE_OBJECT;
    }

    /**
     * Each metric's column is handed to that metric's number mapper, as {@link #parseCreateField} hands it each metric's value, so the
     * field takes the batch path only where all of those mappers do. A batch whose paths are not exactly the mapped metrics falls back
     * here: the row path rejects an unknown or unmapped metric, a dotted key, and an object missing a metric. Other unsupported shapes
     * are refused per batch in {@link #mapColumnGroupBatch}.
     */
    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        if (relativePaths.isEmpty() == false && metricsByPath.keySet().equals(relativePaths) == false) {
            return false;
        }
        for (NumberFieldMapper metricFieldMapper : metricFieldMappers.values()) {
            if (metricFieldMapper.supportsColumnarParse(indexSettings, Set.of()) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Makes the checks {@link #parseCreateField} makes itself on every document of the batch, then hands each metric's column to its
     * number mapper, which parses and indexes the values as it does for the row path's {@link NumberFieldMapper#value} and
     * {@link NumberFieldMapper#indexValue}.
     *
     * <p>Any document the row path would reject raises an exception, falling the whole batch back to the row path — the only path
     * that can record a malformed value in {@code _ignored_source}, or raise the per-document parse error when {@code ignore_malformed}
     * is off.
     */
    @Override
    public void mapColumnGroupBatch(BatchMappingContext ctx, EscfColumn[] columns, SubFieldPath[] relativePaths) {
        assert columns.length == relativePaths.length : columns.length + " columns vs " + relativePaths.length + " paths";
        final EnumMap<Metric, EscfColumn> columnsByMetric = new EnumMap<>(Metric.class);
        for (int k = 0; k < relativePaths.length; k++) {
            final Metric metric = metricsByPath.get(relativePaths[k]);
            if (metric == null) {
                throw unsupported("column group has unexpected sub-field path " + relativePaths[k]);
            }
            if (columnsByMetric.put(metric, columns[k]) != null) {
                throw unsupported("column group has duplicate [" + metric + "] key");
            }
        }
        if (columns.length == 0) {
            return;
        }
        if (columnsByMetric.size() != metrics.size()) {
            throw unsupported("column group must contain all metrics " + metrics);
        }
        validateColumns(columnsByMetric, columns[0].docCount());
        for (Map.Entry<Metric, EscfColumn> entry : columnsByMetric.entrySet()) {
            metricFieldMappers.get(entry.getKey()).mapColumnBatch(ctx, entry.getValue());
        }
    }

    /**
     * The checks of {@link #parseCreateField} that its number mappers do not make: every document with the field has all metrics, each
     * a number, the max is not below the min, and the value count is not negative. The number mappers then parse each value as for the
     * row path.
     */
    private void validateColumns(EnumMap<Metric, EscfColumn> columnsByMetric, int docCount) {
        final EnumMap<Metric, Function<String, RuntimeException>> errors = new EnumMap<>(Metric.class);
        for (Metric metric : columnsByMetric.keySet()) {
            errors.put(metric, message -> unsupported("[" + metric + "] " + message));
        }
        final EnumMap<Metric, EscfColumnCursor> cursorsByMetric = new EnumMap<>(Metric.class);
        for (Map.Entry<Metric, EscfColumn> entry : columnsByMetric.entrySet()) {
            cursorsByMetric.put(entry.getKey(), entry.getValue().cursor());
        }
        final EscfColumnCursor minCursor = cursorsByMetric.get(Metric.min);
        final EscfColumnCursor maxCursor = cursorsByMetric.get(Metric.max);
        final EscfColumnCursor valueCountCursor = cursorsByMetric.get(Metric.value_count);
        for (int row = 0; row < docCount; row++) {
            int presentMetrics = 0;
            for (EscfColumnCursor cursor : cursorsByMetric.values()) {
                if (cursor.next() && cursor.isPresent()) {
                    presentMetrics++;
                }
            }
            if (presentMetrics == 0) {
                continue;
            }
            if (presentMetrics != cursorsByMetric.size()) {
                throw unsupported("in document [" + row + "] must contain all metrics " + metrics);
            }
            // parseCreateField demands a number for each metric before its number mapper parses it, so no string or null is coerced.
            for (Map.Entry<Metric, EscfColumnCursor> entry : cursorsByMetric.entrySet()) {
                EscfNumbers.doubleValue(entry.getValue(), errors.get(entry.getKey()));
            }
            if (minCursor != null && maxCursor != null) {
                final double min = EscfNumbers.doubleValue(minCursor, errors.get(Metric.min));
                final double max = EscfNumbers.doubleValue(maxCursor, errors.get(Metric.max));
                if (max < min) {
                    throw unsupported("in document [" + row + "] max value cannot be smaller than min value");
                }
            }
            if (valueCountCursor != null && EscfNumbers.longValue(valueCountCursor, errors.get(Metric.value_count)) < 0) {
                throw unsupported("in document [" + row + "] [" + Metric.value_count + "] cannot be a negative number");
            }
        }
    }

    /**
     * Handles the leaf at the field's own path, which the encoder produces for {@code {"field": null}}. A null value indexes nothing,
     * so an all-null column emits no output column; every other value form there, such as an empty object, is malformed or
     * multi-valued and belongs to the row path.
     */
    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn column) {
        final EscfColumnCursor cursor = column.cursor();
        while (cursor.nextPresent()) {
            if (cursor.isNull() == false) {
                throw unsupported("at own path uses an unsupported value form for columnar batch indexing");
            }
        }
    }

    private UnsupportedOperationException unsupported(String message) {
        return new UnsupportedOperationException(CONTENT_TYPE + " [" + fullPath() + "] " + message);
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        return new SyntheticSourceSupport.Native(
            () -> new CompositeSyntheticFieldLoader(
                leafName(),
                fullPath(),
                new AggregateMetricSyntheticFieldLoader(fullPath(), metrics),
                CompositeSyntheticFieldLoader.malformedFallbackLayer(this, indexSettings)
            )
        );
    }

    public static class AggregateMetricSyntheticFieldLoader implements CompositeSyntheticFieldLoader.DocValuesLayer {
        private final String name;
        private final EnumSet<Metric> metrics;
        private final Map<Metric, SortedNumericDocValues> metricDocValues = new EnumMap<>(Metric.class);
        private final Set<Metric> metricHasValue = EnumSet.noneOf(Metric.class);

        protected AggregateMetricSyntheticFieldLoader(String name, EnumSet<Metric> metrics) {
            this.name = name;
            this.metrics = metrics;
        }

        @Override
        public String fieldName() {
            return name;
        }

        @Override
        public long valueCount() {
            return hasValue() ? 1 : 0;
        }

        @Override
        public DocValuesLoader docValuesLoader(LeafReader reader, int[] docIdsInLeaf) throws IOException {
            metricDocValues.clear();
            for (Metric m : metrics) {
                String fieldName = subfieldName(name, m);
                SortedNumericDocValues dv = SortedNumericDocValuesSyntheticFieldLoaderLayer.docValuesOrNull(reader, fieldName);
                if (dv != null) {
                    metricDocValues.put(m, dv);
                }
            }

            if (metricDocValues.isEmpty()) {
                return null;
            }

            return new AggregateDocValuesLoader();
        }

        @Override
        public boolean hasValue() {
            return metricHasValue.isEmpty() == false;
        }

        @Override
        public void write(XContentBuilder b) throws IOException {
            if (metricHasValue.isEmpty()) {
                return;
            }
            b.startObject();
            for (Map.Entry<Metric, SortedNumericDocValues> entry : metricDocValues.entrySet()) {
                if (metricHasValue.contains(entry.getKey())) {
                    String metricName = entry.getKey().name();
                    long value = entry.getValue().nextValue();
                    if (entry.getKey() == Metric.value_count) {
                        b.field(metricName, value);
                    } else {
                        b.field(metricName, NumericUtils.sortableLongToDouble(value));
                    }
                }
            }
            b.endObject();
        }

        private class AggregateDocValuesLoader implements DocValuesLoader {
            @Override
            public boolean advanceToDoc(int docId) throws IOException {
                // It is required that all defined metrics must exist. In this case
                // it is enough to check for the first docValue. However, in the future
                // we may relax the requirement of all metrics existing. In this case
                // we should check the doc value for each metric separately
                metricHasValue.clear();
                for (Map.Entry<Metric, SortedNumericDocValues> e : metricDocValues.entrySet()) {
                    if (e.getValue().advanceExact(docId)) {
                        metricHasValue.add(e.getKey());
                    }
                }

                return metricHasValue.isEmpty() == false;
            }
        }
    }

}
