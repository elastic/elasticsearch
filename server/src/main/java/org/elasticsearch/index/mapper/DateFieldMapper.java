/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSortSortedNumericDocValuesRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.geo.ShapeRelation;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.time.DateFormatters;
import org.elasticsearch.common.time.DateMathParser;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.common.util.LocaleUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfLongColumn;
import org.elasticsearch.escf.LuceneLongColumn;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexNumericFieldData.NumericType;
import org.elasticsearch.index.fielddata.SortedNumericLongValues;
import org.elasticsearch.index.fielddata.SourceValueFetcherSortedNumericIndexFieldData;
import org.elasticsearch.index.fielddata.plain.SortedNumericIndexFieldData;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.docvalues.LongsBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.fn.RoundToLongsFromDocValuesBlockLoader;
import org.elasticsearch.index.query.DateRangeIncludingNowQuery;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.script.DateFieldScript;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptCompiler;
import org.elasticsearch.script.SortedNumericDocValuesLongFieldScript;
import org.elasticsearch.script.field.DateMillisDocValuesField;
import org.elasticsearch.script.field.DateNanosDocValuesField;
import org.elasticsearch.script.field.ToScriptFieldFactory;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.lookup.FieldValues;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.runtime.LongScriptFieldDistanceFeatureQuery;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.text.NumberFormat;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.LongSupplier;

import static org.elasticsearch.common.time.DateUtils.toLong;
import static org.elasticsearch.common.time.DateUtils.toLongMillis;

/** A {@link FieldMapper} for dates. */
public final class DateFieldMapper extends FieldMapper {

    private static final DeprecationLogger DEPRECATION_LOGGER = DeprecationLogger.getLogger(DateFieldMapper.class);
    private static final Logger logger = LogManager.getLogger(DateFieldMapper.class);

    public static final String CONTENT_TYPE = "date";
    public static final String DATE_NANOS_CONTENT_TYPE = "date_nanos";
    public static final Locale DEFAULT_LOCALE = Locale.ENGLISH;
    // although the locale doesn't affect the results, tests still check formatter equality, which does include locale
    public static final DateFormatter DEFAULT_DATE_TIME_FORMATTER = DateFormatter.forPattern("strict_date_optional_time||epoch_millis")
        .withLocale(DEFAULT_LOCALE);
    public static final DateFormatter DEFAULT_DATE_TIME_NANOS_FORMATTER = DateFormatter.forPattern(
        "strict_date_optional_time_nanos||epoch_millis"
    ).withLocale(DEFAULT_LOCALE);
    private static final DateFormatter EPOCH_MILLIS_FORMATTER = DateFormatter.forPattern("epoch_millis").withLocale(DEFAULT_LOCALE);
    private static final DateMathParser EPOCH_MILLIS_PARSER = EPOCH_MILLIS_FORMATTER.toDateMathParser();
    // FieldType constants for the Lucene field variants emitted by the columnar parse path.
    // The compat harness compares frozen FieldType, so the column must carry exactly the same type
    // as the corresponding field produced by the row-major path.
    private static final IndexableFieldType SORTED_NUMERIC_DV_FIELD_TYPE = SortedNumericDocValuesField.TYPE;
    private static final IndexableFieldType SORTED_NUMERIC_DV_INDEXED_FIELD_TYPE = SortedNumericDocValuesField.indexedField("_sentinel", 0L)
        .fieldType();
    private static final IndexableFieldType LONG_FIELD_TYPE = new LongField("_sentinel", 0L, Field.Store.NO).fieldType();
    // Stored-only variant: matches the separate StoredField(name, timestamp) emitted by the row path.
    private static final IndexableFieldType LONG_STORED_ONLY_FIELD_TYPE = new StoredField("_sentinel", 0L).fieldType();

    public enum Resolution {
        MILLISECONDS(CONTENT_TYPE, NumericType.DATE, DateMillisDocValuesField::new) {
            @Override
            public long convert(Instant instant) {
                return toLongMillis(instant);
            }

            @Override
            public long convert(TimeValue timeValue) {
                return timeValue.millis();
            }

            @Override
            public long convert(long epochMillis) {
                return epochMillis;
            }

            @Override
            public Instant toInstant(long value) {
                return Instant.ofEpochMilli(value);
            }

            @Override
            public long parsePointAsMillis(byte[] value) {
                return LongPoint.decodeDimension(value, 0);
            }

            @Override
            public long roundDownToMillis(long value) {
                return value;
            }

            @Override
            public long roundUpToMillis(long value) {
                return value;
            }
        },
        NANOSECONDS(DATE_NANOS_CONTENT_TYPE, NumericType.DATE_NANOSECONDS, DateNanosDocValuesField::new) {
            @Override
            public long convert(Instant instant) {
                return toLong(instant);
            }

            @Override
            public long convert(TimeValue timeValue) {
                return timeValue.nanos();
            }

            @Override
            public long convert(long epochMillis) {
                return TimeUnit.MILLISECONDS.toNanos(epochMillis);
            }

            @Override
            public Instant toInstant(long value) {
                return DateUtils.toInstant(value);
            }

            @Override
            public long parsePointAsMillis(byte[] value) {
                return roundDownToMillis(LongPoint.decodeDimension(value, 0));
            }

            @Override
            public long roundDownToMillis(long value) {
                return DateUtils.toMilliSeconds(value);
            }

            @Override
            public long roundUpToMillis(long value) {
                if (value <= 0L) {
                    // if negative then throws an IAE; if zero then return zero
                    return DateUtils.toMilliSeconds(value);
                } else {
                    return DateUtils.toMilliSeconds(value - 1L) + 1L;
                }
            }
        };

        private final String type;
        private final NumericType numericType;
        private final ToScriptFieldFactory<SortedNumericLongValues> toScriptFieldFactory;

        Resolution(String type, NumericType numericType, ToScriptFieldFactory<SortedNumericLongValues> toScriptFieldFactory) {
            this.type = type;
            this.numericType = numericType;
            this.toScriptFieldFactory = toScriptFieldFactory;
        }

        public String type() {
            return type;
        }

        NumericType numericType() {
            return numericType;
        }

        ToScriptFieldFactory<SortedNumericLongValues> getDefaultToScriptFieldFactory() {
            return toScriptFieldFactory;
        }

        /**
         * Convert an {@linkplain Instant} into a long value in this resolution.
         */
        public abstract long convert(Instant instant);

        /**
         * Convert a long value in this resolution into an instant.
         */
        public abstract Instant toInstant(long value);

        /**
         * Convert an {@linkplain TimeValue} into a long value in this resolution.
         */
        public abstract long convert(TimeValue timeValue);

        /**
         * Convert an epoch millis timestamp into a long value in this resolution.
         */
        public abstract long convert(long epochMillis);

        /**
         * Decode the points representation of this field as milliseconds.
         */
        public abstract long parsePointAsMillis(byte[] value);

        /**
         * Round the given raw value down to a number of milliseconds since the epoch.
         */
        public abstract long roundDownToMillis(long value);

        /**
         * Round the given raw value up to a number of milliseconds since the epoch.
         */
        public abstract long roundUpToMillis(long value);

        public static Resolution ofOrdinal(int ord) {
            for (Resolution resolution : values()) {
                if (ord == resolution.ordinal()) {
                    return resolution;
                }
            }
            throw new IllegalArgumentException("unknown resolution ordinal [" + ord + "]");
        }
    }

    private static DateFieldMapper toType(FieldMapper in) {
        return (DateFieldMapper) in;
    }

    public static final class Builder extends FieldMapper.Builder {

        private final Parameter<Boolean> index;
        private final DocValuesParameter docValuesParameters;
        private final Parameter<Boolean> store = Parameter.storeParam(false);

        private final Parameter<Map<String, String>> meta = Parameter.metaParam();

        private final Parameter<String> format;
        private final Parameter<Locale> locale = new Parameter<>(
            "locale",
            false,
            () -> DEFAULT_LOCALE,
            (n, c, o) -> LocaleUtils.parse(o.toString()),
            (xContentBuilder, n, v) -> xContentBuilder.field(n, v.toString()),
            Objects::toString
        );

        private final Parameter<String> nullValue = Parameter.stringParam("null_value", false, null).acceptsNull();
        private final Parameter<Boolean> ignoreMalformed;

        private final Parameter<Script> script = Parameter.scriptParam();
        private final Parameter<OnScriptError> onScriptErrorParam = Parameter.onScriptErrorParam(script);

        private final Resolution resolution;
        private final IndexVersion indexCreatedVersion;
        private final ScriptCompiler scriptCompiler;
        private final IndexSettings indexSettings;

        public Builder(
            String name,
            Resolution resolution,
            DateFormatter dateFormatter,
            ScriptCompiler scriptCompiler,
            IndexSettings indexSettings
        ) {
            super(name);
            this.index = Parameter.indexParam(() -> {
                if (DataStreamTimestampFieldMapper.DEFAULT_PATH.equals(name)) {
                    // The timestamp field needs to be indexed or configured with a skipper, as it's heavily used in range filters.
                    // Strict columnar modes uses index for timestamp only when skippers are disabled.
                    // Other modes use them by default, with special override logic for certain versions and sort configurations.
                    return indexSettings.getMode().isStrictColumnar() == false || indexSettings.useDocValuesSkipper() == false;
                }
                return indexSettings.isIndexDisabledByDefault() == false;
            });
            this.resolution = resolution;
            this.indexCreatedVersion = indexSettings.getIndexVersionCreated();
            this.scriptCompiler = Objects.requireNonNull(scriptCompiler);
            this.docValuesParameters = DocValuesParameter.of(
                DocValuesParameter.defaultValues(
                    indexSettings,
                    DocValuesParameter.Values.ENABLED_LOW_CARDINALITY,
                    DocValuesParameter.Values.Cardinality.LOW
                ),
                indexSettings
            ).withUpdatableSupport();
            this.ignoreMalformed = Parameter.boolParam(
                "ignore_malformed",
                true,
                FieldMapper.IGNORE_MALFORMED_SETTING.get(indexSettings.getSettings())
            );

            this.script.precludesParameters(nullValue, ignoreMalformed);
            addScriptValidation(script, index, () -> docValuesParameters.getValue().enabled());

            DateFormatter defaultFormat = resolution == Resolution.MILLISECONDS
                ? DEFAULT_DATE_TIME_FORMATTER
                : DEFAULT_DATE_TIME_NANOS_FORMATTER;
            this.format = Parameter.stringParam("format", indexCreatedVersion.isLegacyIndexVersion(), defaultFormat.pattern());
            if (dateFormatter != null) {
                this.format.setValue(dateFormatter.pattern());
                this.locale.setValue(dateFormatter.locale());
            }
            this.indexSettings = indexSettings;
        }

        public Builder ignoreMalformed(boolean ignoreMalformed) {
            this.ignoreMalformed.setValue(ignoreMalformed);
            return this;
        }

        DateFormatter buildFormatter() {
            try {
                return DateFormatter.forPattern(format.getValue(), indexCreatedVersion).withLocale(locale.getValue());
            } catch (IllegalArgumentException e) {
                if (indexCreatedVersion.isLegacyIndexVersion()) {
                    logger.warn(() -> "Error parsing format [" + format.getValue() + "] of legacy index, falling back to default", e);
                    return DateFormatter.forPattern(format.getDefaultValue()).withLocale(locale.getValue());
                } else {
                    throw new IllegalArgumentException("Error parsing [format] on field [" + leafName() + "]: " + e.getMessage(), e);
                }
            }
        }

        private FieldValues<Long> scriptValues() {
            if (script.get() == null) {
                return null;
            }
            DateFieldScript.Factory factory = scriptCompiler.compile(script.get(), DateFieldScript.CONTEXT);
            return factory == null
                ? null
                : (lookup, ctx, doc, consumer) -> factory.newFactory(
                    leafName(),
                    script.get().getParams(),
                    lookup,
                    buildFormatter(),
                    OnScriptError.FAIL
                ).newInstance(ctx).runForDoc(doc, consumer::accept);
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] {
                index,
                docValuesParameters,
                docValuesParameters.multiValue(),
                docValuesParameters.nullability(),
                docValuesParameters.onFailure(),
                store,
                format,
                locale,
                nullValue,
                ignoreMalformed,
                script,
                onScriptErrorParam,
                meta };
        }

        private Long parseNullValue(DateFieldType fieldType) {
            if (nullValue.getValue() == null) {
                return null;
            }
            try {
                return fieldType.parse(nullValue.getValue());
            } catch (Exception e) {
                if (indexCreatedVersion.onOrAfter(IndexVersions.V_8_0_0)) {
                    throw new MapperParsingException("Error parsing [null_value] on field [" + leafName() + "]: " + e.getMessage(), e);
                } else {
                    DEPRECATION_LOGGER.warn(
                        DeprecationCategory.MAPPINGS,
                        "date_mapper_null_field",
                        "Error parsing ["
                            + nullValue.getValue()
                            + "] as date in [null_value] on field ["
                            + leafName()
                            + "]); [null_value] will be ignored"
                    );
                    return null;
                }
            }
        }

        /**
         * Determines the appropriate {@link IndexType} for the given field name based on index settings,
         * index creation version, index mode, and other parameters.
         */
        private IndexType indexType(String fullFieldName) {
            // An updatable field cannot have a skip index: a doc-values skip index cannot be updated in place, and
            // validateUpdatableDocValues rejects a skipper. So never skipper an updatable date, even when the index otherwise would.
            if (indexSettings.useDocValuesSkipper()
                && docValuesParameters.getValue().enabled()
                && docValuesParameters.getValue().updatable() == false) {
                // If not indexed, then always use skippers for date fields:
                if (index.get() == false && indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.STANDARD_INDEXES_USE_SKIPPERS)) {
                    return IndexType.skippers();
                }
                // Otherwise if field name @timestamp and it is part of index sorting and index mode is either logsdb and tsdb use skippers:
                if ((indexSettings.getMode().isTsdb() || indexSettings.getMode() == IndexMode.LOGSDB)
                    && indexSettings.getIndexSortConfig() != null
                    && indexSettings.getIndexSortConfig().hasSortOnField(fullFieldName)
                    && DataStreamTimestampFieldMapper.DEFAULT_PATH.equals(fullFieldName)) {
                    return IndexType.skippers();
                }
            }
            if (indexCreatedVersion.isLegacyIndexVersion()) {
                return IndexType.archivedPoints(docValuesParameters.get().enabled());
            }
            return IndexType.points(index.get(), docValuesParameters.get().enabled());
        }

        @Override
        public String contentType() {
            return resolution.type();
        }

        @Override
        public void normalize(MapperBuilderContext context) {
            super.normalize(context);
            disallowMalformedDataStreamTimestamp(context);
        }

        private void disallowMalformedDataStreamTimestamp(MapperBuilderContext context) {
            if (DataStreamTimestampFieldMapper.DEFAULT_PATH.equals(context.buildFullName(leafName()))
                && context.isDataStream()
                && ignoreMalformed.isConfigured() == false) {
                ignoreMalformed.setValue(false);
            }
        }

        @Override
        public DateFieldMapper build(MapperBuilderContext context) {
            final String fullFieldName = context.buildFullName(leafName());
            IndexType indexType = indexType(fullFieldName);

            String offsetsFieldName = FieldArrayContext.getOffsetsFieldName(
                context,
                indexSettings.sourceKeepMode(),
                docValuesParameters.getValue().enabled(),
                store.getValue(),
                this,
                indexSettings.getIndexVersionCreated(),
                IndexVersions.SYNTHETIC_SOURCE_STORE_ARRAYS_NATIVELY_NUMBER,
                indexSettings.getMode().isStrictColumnar(),
                docValuesParameters.getValue().multiValue()
            );

            boolean readInArrayOrder = offsetsFieldName != null
                && docValuesParameters.getValue().multiValue()
                && indexSettings.getMode().isStrictColumnar();

            DateFieldType ft = new DateFieldType(
                fullFieldName,
                indexType,
                store.getValue(),
                context.isSourceSynthetic(),
                buildFormatter(),
                resolution,
                nullValue.getValue(),
                scriptValues(),
                meta.getValue(),
                readInArrayOrder,
                script.get() == null && docValuesParameters.getValue().multiValue() == false
            );

            FieldMapper.validateUpdatableDocValues(
                fullFieldName,
                docValuesParameters.getValue(),
                FieldMapper.UpdatableDocValuesChecks.builder()
                    .indexed(index.getValue())
                    .hasSkipper(ft.hasDocValuesSkipper())
                    // A sorted-numeric column updates a single value at a time, so an updatable date must be single-valued.
                    .allowMultiValue(false)
                    .hasMultiFields(multiFieldsBuilder.hasMultiFields())
                    // Reject only an explicit ignore_malformed; an index-mode default (logsdb enables it for every field) is tolerated.
                    .ignoreMalformed(ignoreMalformed.isConfigured() && ignoreMalformed.getValue())
                    .hasScript(script.get() != null)
                    .build(),
                indexSettings
            );

            Long nullTimestamp = parseNullValue(ft);
            disallowMalformedDataStreamTimestamp(context);
            hasScript = script.get() != null;
            onScriptError = onScriptErrorParam.get();
            return new DateFieldMapper(
                leafName(),
                ft,
                builderParams(this, context),
                nullTimestamp,
                resolution,
                context.isSourceSynthetic(),
                this,
                offsetsFieldName,
                context.isDataStream()
            );
        }
    }

    public static final TypeParser MILLIS_PARSER = createTypeParserWithLegacySupport(
        (n, c) -> new Builder(n, Resolution.MILLISECONDS, c.getDateFormatter(), c.scriptCompiler(), c.getIndexSettings())
    );

    public static final TypeParser NANOS_PARSER = createTypeParserWithLegacySupport(
        (n, c) -> new Builder(n, Resolution.NANOSECONDS, c.getDateFormatter(), c.scriptCompiler(), c.getIndexSettings())
    );

    public static final class DateFieldType extends MappedFieldType {
        final DateFormatter dateTimeFormatter;
        final DateMathParser dateMathParser;
        private final Resolution resolution;
        private final String nullValue;
        private final FieldValues<Long> scriptValues;
        private final boolean isSyntheticSource;
        private final boolean readInArrayOrder;
        private final boolean staticallySingleValued;

        public DateFieldType(
            String name,
            IndexType indexType,
            boolean isStored,
            boolean isSyntheticSource,
            DateFormatter dateTimeFormatter,
            Resolution resolution,
            String nullValue,
            FieldValues<Long> scriptValues,
            Map<String, String> meta
        ) {
            this(name, indexType, isStored, isSyntheticSource, dateTimeFormatter, resolution, nullValue, scriptValues, meta, false, false);
        }

        public DateFieldType(
            String name,
            IndexType indexType,
            boolean isStored,
            boolean isSyntheticSource,
            DateFormatter dateTimeFormatter,
            Resolution resolution,
            String nullValue,
            FieldValues<Long> scriptValues,
            Map<String, String> meta,
            boolean readInArrayOrder,
            boolean staticallySingleValued
        ) {
            super(name, indexType, isStored, meta);
            this.dateTimeFormatter = dateTimeFormatter;
            this.dateMathParser = dateTimeFormatter.toDateMathParser();
            this.resolution = resolution;
            this.nullValue = nullValue;
            this.scriptValues = scriptValues;
            this.isSyntheticSource = isSyntheticSource;
            this.readInArrayOrder = readInArrayOrder;
            this.staticallySingleValued = staticallySingleValued;
        }

        @Override
        public boolean isStaticallySingleValued() {
            return staticallySingleValued;
        }

        public DateFieldType(
            String name,
            IndexType indexType,
            boolean isStored,
            DateFormatter dateTimeFormatter,
            Resolution resolution,
            String nullValue,
            FieldValues<Long> scriptValues,
            Map<String, String> meta
        ) {
            this(name, indexType, isStored, false, dateTimeFormatter, resolution, nullValue, scriptValues, meta);
        }

        public DateFieldType(String name) {
            this(
                name,
                IndexType.points(true, true),
                false,
                DEFAULT_DATE_TIME_FORMATTER,
                Resolution.MILLISECONDS,
                null,
                null,
                Collections.emptyMap()
            );
        }

        public DateFieldType(String name, boolean isIndexed, Resolution resolution) {
            this(
                name,
                IndexType.points(isIndexed, true),
                false,
                DEFAULT_DATE_TIME_FORMATTER,
                resolution,
                null,
                null,
                Collections.emptyMap()
            );
        }

        public DateFieldType(String name, boolean isIndexed) {
            this(name, isIndexed, Resolution.MILLISECONDS);
        }

        public DateFieldType(String name, DateFormatter dateFormatter) {
            this(name, IndexType.points(true, true), false, dateFormatter, Resolution.MILLISECONDS, null, null, Collections.emptyMap());
        }

        public DateFieldType(String name, Resolution resolution) {
            this(name, IndexType.points(true, true), false, DEFAULT_DATE_TIME_FORMATTER, resolution, null, null, Collections.emptyMap());
        }

        public DateFieldType(String name, Resolution resolution, DateFormatter dateFormatter) {
            this(name, IndexType.points(true, true), false, dateFormatter, resolution, null, null, Collections.emptyMap());
        }

        @Override
        public String typeName() {
            return resolution.type();
        }

        public DateFormatter dateTimeFormatter() {
            return dateTimeFormatter;
        }

        public Resolution resolution() {
            return resolution;
        }

        public DateMathParser dateMathParser() {
            return dateMathParser;
        }

        /** Parses UTF-8 like {@link #parse(String)}, avoiding a String allocation on the fast path. */
        public long parse(BytesRef value) {
            long parsed = switch (resolution) {
                case MILLISECONDS -> dateTimeFormatter().tryParseMillis(value.bytes, value.offset, value.length);
                case NANOSECONDS -> dateTimeFormatter().tryParseNanos(value.bytes, value.offset, value.length);
            };
            return parsed == DateFormatter.DECLINED ? parse(value.utf8ToString()) : parsed;
        }

        // Visible for testing.
        public long parse(String value) {
            return resolution.convert(DateFormatters.from(dateTimeFormatter().parse(value), dateTimeFormatter().locale()).toInstant());
        }

        public boolean hasDocValuesSkipper() {
            return indexType.hasDocValuesSkipper();
        }

        @Override
        public TextSearchInfo getTextSearchInfo() {
            return TextSearchInfo.SIMPLE_MATCH_WITHOUT_TERMS;
        }

        /**
         * Format to use to resolve {@link Number}s from the source. Its valid
         * to send the numbers with up to six digits after the decimal place
         * and we'll parse them as {@code millis.nanos}. The source
         * deseralization code isn't particularly careful here and can return
         * {@code double} instead of the exact string in the {@code _source}.
         * So we have to *get* that string.
         * <p>
         * Nik chose not to use {@link String#format} for this because it feels
         * a little wasteful. It'd probably be fine but this makes Nik feel a
         * less bad about the {@code instanceof} and the string allocation.
         */
        private static final NumberFormat NUMBER_FORMAT = NumberFormat.getInstance(Locale.ROOT);
        static {
            NUMBER_FORMAT.setGroupingUsed(false);
            NUMBER_FORMAT.setMaximumFractionDigits(6);
        }

        @Override
        public boolean mayExistInIndex(SearchExecutionContext context) {
            return context.fieldExistsInIndex(this.name());
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            DateFormatter defaultFormatter = dateTimeFormatter();
            DateFormatter formatter = format != null
                ? DateFormatter.forPattern(format).withLocale(defaultFormatter.locale())
                : defaultFormatter;
            if (scriptValues != null) {
                return FieldValues.valueFetcher(scriptValues, v -> format((long) v, formatter), context);
            }
            return new SourceValueFetcher(name(), context, nullValue) {
                @Override
                public String parseSourceValue(Object value) {
                    String date = value instanceof Number ? NUMBER_FORMAT.format(value) : value.toString();
                    // TODO can we emit a warning if we're losing precision here? I'm not sure we can.
                    return format(parse(date), formatter);
                }
            };
        }

        // returns a Long to support source fallback which emulates numeric doc values for dates
        private SourceValueFetcher sourceValueFetcher(Set<String> sourcePaths, IndexSettings indexSettings) {
            return new SourceValueFetcher(sourcePaths, nullValue, indexSettings.getIgnoredSourceFormat()) {
                @Override
                public Long parseSourceValue(Object value) {
                    String date = value instanceof Number ? NUMBER_FORMAT.format(value) : value.toString();
                    return parse(date);
                }
            };
        }

        private String format(long timestamp, DateFormatter formatter) {
            ZonedDateTime dateTime = resolution().toInstant(timestamp).atZone(ZoneOffset.UTC);
            return formatter.format(dateTime);
        }

        @Override
        public boolean isSearchable() {
            return indexType.hasPoints() || hasDocValues();
        }

        @Override
        public Query termQuery(Object value, @Nullable SearchExecutionContext context) {
            return rangeQuery(value, value, true, true, ShapeRelation.INTERSECTS, null, null, context);
        }

        @Override
        public Query rangeQuery(
            Object lowerTerm,
            Object upperTerm,
            boolean includeLower,
            boolean includeUpper,
            ShapeRelation relation,
            @Nullable ZoneId timeZone,
            @Nullable DateMathParser forcedDateParser,
            SearchExecutionContext context
        ) {
            failIfNotIndexedNorDocValuesFallback(context);
            if (relation == ShapeRelation.DISJOINT) {
                throw new IllegalArgumentException("Field [" + name() + "] of type [" + typeName() + "] does not support DISJOINT ranges");
            }
            DateMathParser parser = resolveDateMathParser(forcedDateParser, lowerTerm, upperTerm);
            return dateRangeQuery(
                lowerTerm,
                upperTerm,
                includeLower,
                includeUpper,
                timeZone,
                parser,
                context,
                resolution,
                name(),
                (l, u) -> {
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
            );
        }

        public static Query dateRangeQuery(
            Object lowerTerm,
            Object upperTerm,
            boolean includeLower,
            boolean includeUpper,
            @Nullable ZoneId timeZone,
            DateMathParser parser,
            SearchExecutionContext context,
            Resolution resolution,
            String fieldName,
            BiFunction<Long, Long, Query> builder
        ) {
            return handleNow(context, nowSupplier -> {
                long l, u;
                if (lowerTerm == null) {
                    l = Long.MIN_VALUE;
                } else {
                    l = parseToLong(lowerTerm, includeLower == false, timeZone, parser, nowSupplier, resolution);
                    if (includeLower == false) {
                        ++l;
                    }
                    context.setTimeRangeFilterFromMillis(fieldName, l, resolution);
                }
                if (upperTerm == null) {
                    u = Long.MAX_VALUE;
                } else {
                    u = parseToLong(upperTerm, includeUpper, timeZone, parser, nowSupplier, resolution);
                    if (includeUpper == false) {
                        --u;
                    }
                }
                return builder.apply(l, u);
            });
        }

        /**
         * Handle {@code now} in queries.
         * @param context context from which to read the current time
         * @param builder build the query
         * @return the result of the builder, wrapped in {@link DateRangeIncludingNowQuery} if {@code now} was used.
         */
        public static Query handleNow(SearchExecutionContext context, Function<LongSupplier, Query> builder) {
            boolean[] nowUsed = new boolean[1];
            LongSupplier nowSupplier = () -> {
                nowUsed[0] = true;
                return context.nowInMillis();
            };
            Query query = builder.apply(nowSupplier);
            return nowUsed[0] ? new DateRangeIncludingNowQuery(query) : query;
        }

        public long parseToLong(Object value, boolean roundUp, @Nullable ZoneId zone, DateMathParser dateParser, LongSupplier now) {
            dateParser = dateParser == null ? dateMathParser() : dateParser;
            return parseToLong(value, roundUp, zone, dateParser, now, resolution);
        }

        public static long parseToLong(
            Object value,
            boolean roundUp,
            @Nullable ZoneId zone,
            DateMathParser dateParser,
            LongSupplier now,
            Resolution resolution
        ) {
            return resolution.convert(dateParser.parse(BytesRefs.toString(value), now, roundUp, zone));
        }

        /**
         * Similar to the {@link DateFieldType#termQuery} method, but works on dates that are already parsed to a long
         * in the same precision as the field mapper.
         */
        public Query equalityQuery(Long value, @Nullable SearchExecutionContext context) {
            return rangeQuery(value, value, true, true, context);
        }

        /**
         * Similar to the existing
         * {@link DateFieldType#rangeQuery(Object, Object, boolean, boolean, ShapeRelation, ZoneId, DateMathParser, SearchExecutionContext)}
         * method, but works on dates that are already parsed to a long in the same precision as the field mapper.
         */
        public Query rangeQuery(
            Long lowerTerm,
            Long upperTerm,
            boolean includeLower,
            boolean includeUpper,
            SearchExecutionContext context
        ) {
            failIfNotIndexedNorDocValuesFallback(context);
            long l, u;
            if (lowerTerm == null) {
                l = Long.MIN_VALUE;
            } else {
                l = (includeLower == false) ? lowerTerm + 1 : lowerTerm;
            }
            if (upperTerm == null) {
                u = Long.MAX_VALUE;
            } else {
                u = (includeUpper == false) ? upperTerm - 1 : upperTerm;
            }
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
        public Query distanceFeatureQuery(Object origin, String pivot, SearchExecutionContext context) {
            failIfNotIndexedNorDocValuesFallback(context);
            failIfNoDocValuesForDistanceFeature();
            long originLong = parseToLong(origin, true, null, null, context::nowInMillis);
            TimeValue pivotTime = TimeValue.parseTimeValue(pivot, "distance_feature.pivot");
            long pivotLong = resolution.convert(pivotTime);
            // As we already apply boost in AbstractQueryBuilder::toQuery, we always pass a boost of 1.0 to distanceFeatureQuery
            if (indexType.hasPoints()) {
                return LongField.newDistanceFeatureQuery(name(), 1.0f, originLong, pivotLong);
            } else {
                return new LongScriptFieldDistanceFeatureQuery(
                    new Script(""),
                    ctx -> new SortedNumericDocValuesLongFieldScript(name(), context.lookup(), ctx),
                    name(),
                    originLong,
                    pivotLong
                );
            }
        }

        @Override
        public Relation isFieldWithinQuery(
            IndexReader reader,
            Object from,
            Object to,
            boolean includeLower,
            boolean includeUpper,
            ZoneId timeZone,
            DateMathParser dateParser,
            QueryRewriteContext context
        ) throws IOException {
            if (indexType.hasPointsMetadata() == false && hasDocValues()) {
                if (indexType.hasDocValuesSkipper() == false) {
                    // we don't have a quick way to run this check on doc values, so fall back to default assuming we are within bounds
                    return Relation.INTERSECTS;
                }
                long minValue = Long.MAX_VALUE;
                long maxValue = Long.MIN_VALUE;
                List<LeafReaderContext> leaves = reader.leaves();
                if (leaves.isEmpty()) {
                    // no data, so nothing matches
                    return Relation.DISJOINT;
                }
                for (LeafReaderContext ctx : leaves) {
                    DocValuesSkipper skipper = ctx.reader().getDocValuesSkipper(name());
                    if (skipper != null) {
                        minValue = Long.min(minValue, skipper.minValue());
                        maxValue = Long.max(maxValue, skipper.maxValue());
                    }
                }
                return isFieldWithinQuery(minValue, maxValue, from, to, includeLower, includeUpper, timeZone, dateParser, context, name());
            }
            byte[] minPackedValue = PointValues.getMinPackedValue(reader, name());
            if (minPackedValue == null) {
                // no points, so nothing matches
                return Relation.DISJOINT;
            }
            long minValue = LongPoint.decodeDimension(minPackedValue, 0);
            long maxValue = LongPoint.decodeDimension(PointValues.getMaxPackedValue(reader, name()), 0);

            return isFieldWithinQuery(minValue, maxValue, from, to, includeLower, includeUpper, timeZone, dateParser, context, name());
        }

        public DateMathParser resolveDateMathParser(DateMathParser dateParser, Object from, Object to) {
            if (dateParser == null) {
                if (from instanceof Number || to instanceof Number) {
                    // force epoch_millis
                    return EPOCH_MILLIS_PARSER;
                }
                return this.dateMathParser;
            }
            return dateParser;
        }

        public Relation isFieldWithinQuery(
            long minValue,
            long maxValue,
            Object from,
            Object to,
            boolean includeLower,
            boolean includeUpper,
            ZoneId timeZone,
            DateMathParser dateParser,
            QueryRewriteContext context,
            String fieldName
        ) {
            dateParser = resolveDateMathParser(dateParser, from, to);

            long fromInclusive = Long.MIN_VALUE;
            if (from != null) {
                fromInclusive = parseToLong(from, includeLower == false, timeZone, dateParser, context::nowInMillis, resolution);
                if (includeLower == false) {
                    if (fromInclusive == Long.MAX_VALUE) {
                        return Relation.DISJOINT;
                    }
                    ++fromInclusive;
                }
                // we set the time range filter from during rewrite, because this may be the only time we ever parse it,
                // in case the shard gets filtered out and does not run the query phase or all its docs are within the bounds.
                context.setTimeRangeFilterFromMillis(fieldName, fromInclusive, resolution);
            }

            long toInclusive = Long.MAX_VALUE;
            if (to != null) {
                toInclusive = parseToLong(to, includeUpper, timeZone, dateParser, context::nowInMillis, resolution);
                if (includeUpper == false) {
                    if (toInclusive == Long.MIN_VALUE) {
                        return Relation.DISJOINT;
                    }
                    --toInclusive;
                }
            }

            if (minValue >= fromInclusive && maxValue <= toInclusive) {
                return Relation.WITHIN;
            } else if (maxValue < fromInclusive || minValue > toInclusive) {
                return Relation.DISJOINT;
            } else {
                return Relation.INTERSECTS;
            }
        }

        @Override
        public Function<byte[], Number> pointReaderIfPossible() {
            if (indexType.hasPoints()) {
                return resolution()::parsePointAsMillis;
            }
            return null;
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            if (hasDocValues()) {
                BlockLoaderFunctionConfig cfg = blContext.blockLoaderFunctionConfig();
                if (cfg == null) {
                    return new LongsBlockLoader(name(), readInArrayOrder);
                }
                return switch (cfg.function()) {
                    case ROUND_TO -> new RoundToLongsFromDocValuesBlockLoader(
                        name(),
                        ((BlockLoaderFunctionConfig.RoundToLongs) cfg).points()
                    );
                    default -> throw new UnsupportedOperationException("unknown fusion config [" + cfg.function() + "]");
                };
            }
            // supportsBlockLoaderConfig gates which configs are accepted, so reaching here means a programming error
            if (blContext.blockLoaderFunctionConfig() != null) {
                throw new UnsupportedOperationException("function fusing only supported for doc values");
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
            BlockSourceReader.LeafIteratorLookup lookup = isStored() || indexType.hasPoints()
                ? BlockSourceReader.lookupFromFieldNames(blContext.fieldNames(), name())
                : BlockSourceReader.lookupMatchingAll();
            return new BlockSourceReader.LongsBlockLoader(
                sourceValueFetcher(blContext.sourcePaths(name()), blContext.indexSettings()),
                lookup
            );
        }

        @Override
        public boolean supportsBlockLoaderConfig(BlockLoaderFunctionConfig config, FieldExtractPreference preference) {
            if (hasDocValues()) {
                return switch (config.function()) {
                    case ROUND_TO -> indexType.hasDocValuesSkipper();
                    default -> false;
                };
            }
            return false;
        }

        private FallbackSyntheticSourceBlockLoader.Reader<?> fallbackSyntheticSourceBlockLoaderReader() {
            Function<String, Long> dateParser = this::parse;

            return new FallbackSyntheticSourceBlockLoader.SingleValueReader<Long>(nullValue) {
                @Override
                public void convertValue(Object value, List<Long> accumulator) {
                    try {
                        String date = value instanceof Number ? NUMBER_FORMAT.format(value) : value.toString();
                        accumulator.add(dateParser.apply(date));
                    } catch (Exception e) {
                        // Malformed value, skip it
                    }
                }

                @Override
                protected void parseNonNullValue(XContentParser parser, List<Long> accumulator) throws IOException {
                    // Aligned with implementation of `parseCreateField(XContentParser)`
                    try {
                        String dateAsString = parser.textOrNull();

                        if (dateAsString == null) {
                            accumulator.add(dateParser.apply(nullValue));
                        } else {
                            accumulator.add(dateParser.apply(dateAsString));
                        }
                    } catch (Exception e) {
                        // Malformed value, skip it
                    }
                }

                @Override
                public void writeToBlock(List<Long> values, BlockLoader.Builder blockBuilder) {
                    var longBuilder = (BlockLoader.LongBuilder) blockBuilder;

                    for (var value : values) {
                        longBuilder.appendLong(value);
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
                return new SortedNumericIndexFieldData.Builder(
                    name(),
                    resolution.numericType(),
                    resolution.getDefaultToScriptFieldFactory(),
                    indexType
                );
            }

            if (operation == FielddataOperation.SCRIPT) {
                SearchLookup searchLookup = fieldDataContext.lookupSupplier().get();
                Set<String> sourcePaths = fieldDataContext.sourcePathsLookup().apply(name());

                return new SourceValueFetcherSortedNumericIndexFieldData.Builder(
                    name(),
                    resolution.numericType().getValuesSourceType(),
                    sourceValueFetcher(sourcePaths, fieldDataContext.indexSettings()),
                    searchLookup,
                    resolution.getDefaultToScriptFieldFactory()
                );
            }

            throw new IllegalStateException("unknown field data operation [" + operation.name() + "]");
        }

        @Override
        public Object valueForDisplay(Object value) {
            Long val = (Long) value;
            if (val == null) {
                return null;
            }
            return dateTimeFormatter().format(resolution.toInstant(val).atZone(ZoneOffset.UTC));
        }

        @Override
        public DocValueFormat docValueFormat(@Nullable String format, ZoneId timeZone) {
            DateFormatter dateTimeFormatter = this.dateTimeFormatter;
            if (format != null) {
                dateTimeFormatter = DateFormatter.forPattern(format).withLocale(dateTimeFormatter.locale());
            }
            if (timeZone == null) {
                timeZone = ZoneOffset.UTC;
            }
            // the resolution here is always set to milliseconds, as aggregations use this formatter mainly and those are always in
            // milliseconds. The only special case here is docvalue fields, which are handled somewhere else
            // TODO maybe aggs should force millis because lots so of other places want nanos?
            return new DocValueFormat.DateTime(dateTimeFormatter, timeZone, Resolution.MILLISECONDS);
        }
    }

    private final boolean stored;
    private final boolean indexed;
    private final DocValuesParameter.Values docValuesParameters;
    private final DocValuesFieldFactory dvFactory;
    private final boolean ignoreMalformed;
    private final Long nullValue;
    private final Resolution resolution;
    private final boolean isSourceSynthetic;

    private final FieldValues<Long> scriptValues;

    private final boolean isDataStreamTimestampField;
    private final IndexSettings indexSettings;
    private final String offsetsFieldName;
    private final CheckedBiConsumer<XContentBuilder, Comparable<?>, IOException> offsetsFallback;

    private DateFieldMapper(
        String leafName,
        MappedFieldType mappedFieldType,
        BuilderParams builderParams,
        Long nullValue,
        Resolution resolution,
        boolean isSourceSynthetic,
        Builder builder,
        String offsetsFieldName,
        boolean isDataStream
    ) {
        super(leafName, mappedFieldType, builderParams);
        this.stored = builder.store.getValue();
        this.indexed = builder.index.getValue();
        this.docValuesParameters = builder.docValuesParameters.getValue();
        this.dvFactory = new DocValuesFieldFactory(
            docValuesParameters.multiValue(),
            ((DateFieldType) mappedFieldType).hasDocValuesSkipper(),
            builder.indexSettings.getIndexVersionCreated()
        );
        this.ignoreMalformed = builder.ignoreMalformed.getValue();
        this.nullValue = nullValue;
        this.resolution = resolution;
        this.isSourceSynthetic = isSourceSynthetic;
        this.scriptValues = builder.scriptValues();
        this.isDataStreamTimestampField = isDataStream && mappedFieldType.name().equals(DataStreamTimestampFieldMapper.DEFAULT_PATH);
        this.indexSettings = builder.indexSettings;
        this.offsetsFieldName = offsetsFieldName;
        // The recorded value is the parsed timestamp in this field's resolution; format it like the offsets-aware loader does.
        this.offsetsFallback = (b, v) -> b.value(fieldType().format((Long) v, fieldType().dateTimeFormatter()));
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
    public DateFieldType fieldType() {
        return (DateFieldType) super.fieldType();
    }

    @Override
    protected String contentType() {
        return fieldType().resolution.type();
    }

    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        // ignore_malformed is not enforced by mapColumnBatch — it falls back per document at parse time.
        return docValuesParameters.enabled();
    }

    @Override
    public boolean isDocValuesUpdatable() {
        return docValuesParameters.updatable();
    }

    @Override
    public void encodeDocValuesUpdate(List<Object> values, DocValuesUpdateSink sink) {
        // Parse the value to a timestamp in the field's resolution exactly as indexing and source parsing do
        // (DateFieldType#parse), so an in-place update stores the same long a reindex of the field would. A sorted-numeric column takes a
        // single value per update.
        Object value = values.get(0);
        String date = value instanceof Number ? DateFieldType.NUMBER_FORMAT.format(value) : value.toString();
        sink.numeric(fullPath(), fieldType().parse(date));
    }

    @Override
    public DocValuesUpdateSourceReader docValuesUpdateSourceReader(LeafReader reader) throws IOException {
        // An updatable date is single-valued sorted-numeric doc values (see DocValuesFieldFactory); format the stored timestamp back to
        // the source representation with the field's date formatter.
        SortedNumericDocValues docValues = DocValues.getSortedNumeric(reader, fullPath());
        DateFormatter formatter = fieldType().dateTimeFormatter();
        return doc -> docValues.advanceExact(doc) ? fieldType().format(docValues.nextValue(), formatter) : null;
    }

    @Override
    protected boolean shouldEnforceSingleValueBatch() {
        return docValuesParameters.multiValue() == false;
    }

    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        final EscfColumnData outData = switch (source.kind()) {
            case EscfColumnKind.STRING -> datesFromStrings(source, ctx.recycler());
            case EscfColumnKind.LONG -> datesFromLongs(source, ctx.recycler());
            default -> throw new UnsupportedOperationException(
                Strings.format(
                    "mapColumnBatch: ESCF column kind [%s] is not yet supported for date field [%s]",
                    EscfColumnKind.name(source.kind()),
                    fullPath()
                )
            );
        };
        // The converted column owns its buffers; register it once even though several views may wrap it.
        ctx.addResource(outData);
        final IndexableFieldType columnFieldType;
        if (fieldType().hasDocValuesSkipper()) {
            columnFieldType = SORTED_NUMERIC_DV_INDEXED_FIELD_TYPE;
        } else if (indexed) {
            columnFieldType = LONG_FIELD_TYPE;
        } else {
            columnFieldType = SORTED_NUMERIC_DV_FIELD_TYPE;
        }
        ctx.addColumn(LuceneLongColumn.of(outData, fieldType().name(), columnFieldType, LongColumn.NumericKind.LONG));
        if (stored) {
            ctx.addColumn(LuceneLongColumn.of(outData, fieldType().name(), LONG_STORED_ONLY_FIELD_TYPE, LongColumn.NumericKind.LONG));
        }
        // Publish the timestamp ESCF column on the context so that postColumnarParse hooks
        // (DataStreamTimestampFieldMapper, TsidExtractingIdFieldMapper) can read per-document
        // values without re-scanning the Lucene column list. Mirrors DateFieldMapper.indexValue's
        // DataStreamTimestampFieldMapper.storeTimestampValueForReuse call on the row path.
        if (isDataStreamTimestampField && ctx.isDataStreamTimestampFieldEnabled()) {
            ctx.setTimestamps((EscfLongColumn) EscfColumn.from(outData));
        }
    }

    private EscfColumnData datesFromStrings(EscfColumn source, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = newLongColumn(recycler)) {
            // retainValues=false: each value is parsed inside the loop body, before the cursor advances.
            final ObjectTupleCursor<BytesRef> cursor = source.bytesRefCursor(false);
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                final BytesRef value = cursor.value();
                if (value == null) {
                    if (nullValue != null) {
                        builder.setLong(doc, nullValue);
                    }
                    // else leave absent — no slot written, validity bit stays clear
                } else {
                    builder.setLong(doc, fieldType().parse(value));
                }
            }
            return builder.finish(source.docCount());
        }
    }

    // TODO: This can be zero-copy.
    private EscfColumnData datesFromLongs(EscfColumn source, Recycler<BytesRef> recycler) {
        final boolean epochCompatible;
        {
            final var dateFormatter = fieldType().dateTimeFormatter();
            epochCompatible = dateFormatter.equals(DEFAULT_DATE_TIME_FORMATTER)
                || dateFormatter.equals(DEFAULT_DATE_TIME_NANOS_FORMATTER)
                || dateFormatter.equals(EPOCH_MILLIS_FORMATTER);
        }
        try (EscfColumnBuilder builder = newLongColumn(recycler)) {
            final LongTupleCursor cursor = source.longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                final long raw = cursor.longValue();
                builder.setLong(doc, epochCompatible ? resolution.convert(raw) : fieldType().parse(Long.toString(raw)));
            }
            return builder.finish(source.docCount());
        }
    }

    private static EscfColumnBuilder newLongColumn(Recycler<BytesRef> recycler) {
        EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler);
        builder.lockScalar(EscfColumnKind.LONG);
        return builder;
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {

        long timestamp;
        if (context.parser().currentToken() == XContentParser.Token.VALUE_NULL) {
            if (nullValue == null) {
                if (FieldArrayContext.shouldRecordOffsets(context, offsetsFieldName, docValuesParameters.multiValue())) {
                    context.getOffSetContext().recordNull(context, offsetsFieldName, offsetsFallback);
                }
                return;
            }
            timestamp = nullValue;
        } else if (isEpochMillis(context)) {
            timestamp = resolution.convert(context.parser().longValue());
        } else if (context.parser().currentToken() == XContentParser.Token.START_OBJECT
            || context.parser().currentToken() == XContentParser.Token.START_ARRAY) {
                // Objects and arrays cannot be parsed as dates; handle them here so that
                // ignore_malformed can catch them. Without this check, parser.text() below
                // throws an exception whose type is not in the catch list, bypassing ignore_malformed.
                if (ignoreMalformed) {
                    context.addIgnoredField(mappedFieldType.name());
                    if (isSourceSynthetic) {
                        FallbackPostMapper.captureMalformed(context, fullPath(), offsetsFieldName, docValuesParameters.multiValue());
                    } else {
                        context.parser().skipChildren();
                    }
                    return;
                } else {
                    throw new IllegalArgumentException("Cannot parse object or array as a date value");
                }
            } else {
                // Otherwise, attempt to parse the date as if it's a string
                try {
                    timestamp = fieldType().parse(context.parser().text());
                } catch (IllegalArgumentException | ElasticsearchParseException | DateTimeException | ArithmeticException e) {
                    if (ignoreMalformed) {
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

        indexValue(context, timestamp);
        if (FieldArrayContext.shouldRecordOffsets(context, offsetsFieldName, docValuesParameters.multiValue())) {
            context.getOffSetContext().recordOffset(offsetsFieldName, timestamp, offsetsFallback);
        }
    }

    /*
     If the value is a long and the date formater parses epoch millis, we can index the value directly.
     This avoids the overhead of converting the long to a string and then parsing it back to a long via a date formatter.
     Note that checking for the date formatter containing "epoch_millis" is not sufficient,
     as there may be other formats compatible with a long value before "epoch_millis" (e.g., "epoch_second||epoch_millis").
    */
    private boolean isEpochMillis(DocumentParserContext context) throws IOException {
        DateFormatter dateFormatter = fieldType().dateTimeFormatter();
        return context.parser().currentToken() == XContentParser.Token.VALUE_NUMBER
            && context.parser().numberType() == XContentParser.NumberType.LONG
            && (dateFormatter.equals(DEFAULT_DATE_TIME_FORMATTER)
                || dateFormatter.equals(DEFAULT_DATE_TIME_NANOS_FORMATTER)
                || dateFormatter.equals(EPOCH_MILLIS_FORMATTER));
    }

    private void indexValue(DocumentParserContext context, long timestamp) {
        // DataStreamTimestampFieldMapper and TsidExtractingFieldMapper need to use timestamp value,
        // so when this is true we store it in a well-known place
        // instead of forcing them to iterate over all fields.
        //
        // DataStreamTimestampFieldMapper is present and enabled both
        // in data streams and standalone indices in time_series mode
        if (isDataStreamTimestampField) {
            DataStreamTimestampFieldMapper.storeTimestampValueForReuse(context.doc(), timestamp);
        }

        if (fieldType().hasDocValuesSkipper()) {
            dvFactory.addNumericField(context.doc(), fieldType().name(), timestamp);
        } else if (indexed && docValuesParameters.enabled()) {
            context.doc().add(new LongField(fieldType().name(), timestamp, Field.Store.NO));
        } else if (docValuesParameters.enabled()) {
            dvFactory.addNumericField(context.doc(), fieldType().name(), timestamp);
        } else if (indexed) {
            context.doc().add(new LongPoint(fieldType().name(), timestamp));
        }
        if (stored) {
            context.doc().add(new StoredField(fieldType().name(), timestamp));
        }
        if (docValuesParameters.enabled() == false && (indexed || stored)) {
            // When the field doesn't have doc values so that we can run exists queries, we also need to index the field name separately.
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
        this.scriptValues.valuesForDoc(searchLookup, readerContext, doc, v -> indexValue(documentParserContext, v));
    }

    @Override
    public boolean ignoreMalformed() {
        return ignoreMalformed;
    }

    public Long getNullValue() {
        return nullValue;
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        if (docValuesParameters.enabled()) {
            return new SyntheticSourceSupport.Native(() -> {
                var layers = new ArrayList<CompositeSyntheticFieldLoader.Layer>(2);
                if (offsetsFieldName != null) {
                    layers.add(
                        new SortedNumericWithOffsetsDocValuesSyntheticFieldLoaderLayer(
                            fullPath(),
                            offsetsFieldName,
                            (b, value) -> b.value(fieldType().format(value, fieldType().dateTimeFormatter()))
                        )
                    );
                } else {
                    layers.add(
                        new SortedNumericDocValuesSyntheticFieldLoaderLayer(
                            fullPath(),
                            (b, value) -> b.value(fieldType().format(value, fieldType().dateTimeFormatter()))
                        )
                    );
                }
                CompositeSyntheticFieldLoader.addFallbackLayers(layers, this, indexSettings);
                return new CompositeSyntheticFieldLoader(leafName(), fullPath(), layers);
            });
        }

        return super.syntheticSourceSupport();
    }
}
