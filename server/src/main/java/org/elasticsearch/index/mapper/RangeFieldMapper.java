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
import org.apache.lucene.index.FilterBinaryDocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.SortField;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.geo.ShapeRelation;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.time.DateMathParser;
import org.elasticsearch.common.util.LocaleUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.FieldData;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.FormattedDocValues;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.fielddata.plain.BinaryDVLeafFieldData;
import org.elasticsearch.index.fielddata.plain.BinaryIndexFieldData;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.docvalues.DateRangeDocValuesLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.DoubleRangeDocValuesLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.MultiValueMode;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.net.InetAddress;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.elasticsearch.index.query.RangeQueryBuilder.GTE_FIELD;
import static org.elasticsearch.index.query.RangeQueryBuilder.GT_FIELD;
import static org.elasticsearch.index.query.RangeQueryBuilder.LTE_FIELD;
import static org.elasticsearch.index.query.RangeQueryBuilder.LT_FIELD;

/** A {@link FieldMapper} for indexing numeric and date ranges, and creating queries */
public class RangeFieldMapper extends FieldMapper {
    public static final boolean DEFAULT_INCLUDE_UPPER = true;
    public static final boolean DEFAULT_INCLUDE_LOWER = true;

    public static final TransportVersion ESQL_LONG_RANGES = TransportVersion.fromName("esql_long_ranges");
    public static final TransportVersion ESQL_DOUBLE_RANGES = TransportVersion.fromName("esql_double_ranges");

    public static class Defaults {
        public static final DateFormatter DATE_FORMATTER = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER;
        public static final Locale LOCALE = DateFieldMapper.DEFAULT_LOCALE;
    }

    // this is private since it has a different default
    static final Setting<Boolean> COERCE_SETTING = Setting.boolSetting("index.mapping.coerce", true, Setting.Property.IndexScope);

    public static class Builder extends FieldMapper.Builder {

        private final Parameter<Boolean> index = Parameter.indexParam(true);
        private final Parameter<Boolean> hasDocValues = Parameter.docValuesParam(true);
        private final Parameter<Boolean> store = Parameter.storeParam(false);
        private final Parameter<Explicit<Boolean>> coerce;
        private final Parameter<String> format = Parameter.stringParam("format", false, Defaults.DATE_FORMATTER.pattern());
        private final Parameter<Locale> locale = new Parameter<>(
            "locale",
            false,
            () -> Defaults.LOCALE,
            (n, c, o) -> LocaleUtils.parse(o.toString()),
            (xContentBuilder, n, v) -> xContentBuilder.field(n, v.toString()),
            Objects::toString
        );
        private final Parameter<Map<String, String>> meta = Parameter.metaParam();

        private final RangeType type;
        private final boolean keepArrayOrder;

        public Builder(String name, RangeType type, IndexSettings indexSettings) {
            this(name, type, COERCE_SETTING.get(indexSettings.getSettings()), keepsArrayOrder(indexSettings));
        }

        public Builder(String name, RangeType type, boolean coerceByDefault, boolean keepArrayOrder) {
            super(name);
            this.type = type;
            this.keepArrayOrder = keepArrayOrder;
            this.coerce = Parameter.explicitBoolParam("coerce", true, coerceByDefault);
            if (this.type != RangeType.DATE) {
                format.neverSerialize();
                locale.neverSerialize();
            }
        }

        public void docValues(boolean hasDocValues) {
            this.hasDocValues.setValue(hasDocValues);
        }

        Builder format(String format) {
            this.format.setValue(format);
            return this;
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] { index, hasDocValues, store, coerce, format, locale, meta };
        }

        protected RangeFieldType setupFieldType(MapperBuilderContext context) {
            String fullName = context.buildFullName(leafName());
            if (format.isConfigured()) {
                if (type != RangeType.DATE) {
                    throw new IllegalArgumentException(
                        "field ["
                            + leafName()
                            + "] of type [range]"
                            + " should not define a dateTimeFormatter unless it is a "
                            + RangeType.DATE
                            + " type"
                    );
                }
                return new RangeFieldType(
                    fullName,
                    IndexType.points(index.get(), hasDocValues.get()),
                    store.getValue(),
                    DateFormatter.forPattern(format.getValue()).withLocale(locale.getValue()),
                    coerce.getValue().value(),
                    keepArrayOrder,
                    meta.getValue()
                );
            }
            if (type == RangeType.DATE) {
                return new RangeFieldType(
                    fullName,
                    IndexType.points(index.get(), hasDocValues.get()),
                    store.getValue(),
                    Defaults.DATE_FORMATTER,
                    coerce.getValue().value(),
                    keepArrayOrder,
                    meta.getValue()
                );
            }
            return new RangeFieldType(
                fullName,
                type,
                IndexType.points(index.get(), hasDocValues.get()),
                store.getValue(),
                coerce.getValue().value(),
                keepArrayOrder,
                meta.getValue()
            );
        }

        @Override
        public String contentType() {
            return type.name;
        }

        @Override
        public RangeFieldMapper build(MapperBuilderContext context) {
            RangeFieldType ft = setupFieldType(context);
            return new RangeFieldMapper(leafName(), ft, builderParams(this, context), type, this);
        }
    }

    /**
     * Strict columnar indices keep a document's ranges in source order. This reads the index settings rather than
     * {@link MapperBuilderContext#isStrictColumnar()}, which is false inside nested objects.
     */
    static boolean keepsArrayOrder(IndexSettings indexSettings) {
        return indexSettings.getMode().isStrictColumnar()
            && indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER);
    }

    public static final class RangeFieldType extends MappedFieldType {
        protected final RangeType rangeType;
        protected final DateFormatter dateTimeFormatter;
        protected final DateMathParser dateMathParser;
        protected final boolean coerce;
        /** Whether the doc values hold a document's ranges in source order, duplicates included, rather than sorted and deduplicated. */
        private final boolean keepArrayOrder;

        public RangeFieldType(
            String name,
            RangeType type,
            IndexType indexType,
            boolean stored,
            boolean coerce,
            boolean keepArrayOrder,
            Map<String, String> meta
        ) {
            super(name, indexType, stored, meta);
            assert type != RangeType.DATE;
            this.rangeType = Objects.requireNonNull(type);
            dateTimeFormatter = null;
            dateMathParser = null;
            this.coerce = coerce;
            this.keepArrayOrder = keepArrayOrder;
        }

        public RangeFieldType(String name, RangeType type) {
            this(name, type, IndexType.points(true, true), false, false, false, Collections.emptyMap());
        }

        public RangeFieldType(
            String name,
            IndexType indexType,
            boolean stored,
            DateFormatter formatter,
            boolean coerce,
            boolean keepArrayOrder,
            Map<String, String> meta
        ) {
            super(name, indexType, stored, meta);
            this.rangeType = RangeType.DATE;
            this.dateTimeFormatter = Objects.requireNonNull(formatter);
            this.dateMathParser = dateTimeFormatter.toDateMathParser();
            this.coerce = coerce;
            this.keepArrayOrder = keepArrayOrder;
        }

        public RangeFieldType(String name, DateFormatter formatter) {
            this(name, IndexType.points(true, true), false, formatter, false, false, Collections.emptyMap());
        }

        boolean keepArrayOrder() {
            return keepArrayOrder;
        }

        public RangeType rangeType() {
            return rangeType;
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            failIfNoDocValues();
            return new BinaryIndexFieldData.Builder(name(), CoreValuesSourceType.RANGE) {
                @Override
                public BinaryIndexFieldData build(IndexFieldDataCache cache, CircuitBreakerService breakerService) {
                    return new BinaryIndexFieldData(name(), CoreValuesSourceType.RANGE) {
                        @Override
                        public BinaryDVLeafFieldData load(LeafReaderContext context) {
                            return new BinaryDVLeafFieldData(context.reader(), getFieldName()) {
                                /**
                                 * The ranges sorted and deduplicated, so aggregations and scripts see the same bytes for the same
                                 * ranges in every index. Other indices already store numeric ranges that way, but store
                                 * {@code ip_range} ranges in hash set order, so those are sorted here too.
                                 */
                                @Override
                                public SortableBinaryDocValues getBytesValues() {
                                    SortableBinaryDocValues values = super.getBytesValues();
                                    if (keepArrayOrder == false && rangeType != RangeType.IP) {
                                        return values;
                                    }
                                    return FieldData.singleton(
                                        new SortedRangesBinaryDocValues(FieldData.unwrapSingleton(values), rangeType)
                                    );
                                }

                                /** The ranges as stored, which is source order in a strict columnar index. */
                                @Override
                                public FormattedDocValues getFormattedValues(DocValueFormat format) {
                                    return new RangeFormattedDocValues(super.getBytesValues(), rangeType, format);
                                }
                            };
                        }

                        @Override
                        public SortField sortField(
                            @Nullable Object missingValue,
                            MultiValueMode sortMode,
                            XFieldComparatorSource.Nested nested,
                            boolean reverse
                        ) {
                            throw new IllegalArgumentException("Sorting by range field [" + name() + "] is not supported");
                        }
                    };
                }
            };
        }

        @Override
        public TextSearchInfo getTextSearchInfo() {
            return TextSearchInfo.SIMPLE_MATCH_WITHOUT_TERMS;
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

            return new SourceValueFetcher(name(), context) {

                @Override
                @SuppressWarnings("unchecked")
                protected Object parseSourceValue(Object value) {
                    RangeType rangeType = rangeType();
                    if ((value instanceof Map) == false) {
                        assert rangeType == RangeType.IP;
                        Tuple<InetAddress, Integer> ipRange = InetAddresses.parseCidr(value.toString());
                        return InetAddresses.toCidrString(ipRange.v1(), ipRange.v2());
                    }

                    Map<String, Object> range = (Map<String, Object>) value;
                    Map<String, Object> parsedRange = new HashMap<>();
                    for (Map.Entry<String, Object> entry : range.entrySet()) {
                        Object parsedValue = rangeType.parseValue(entry.getValue(), coerce, dateMathParser);
                        Object formattedValue = rangeType.formatValue(parsedValue, formatter);
                        parsedRange.put(entry.getKey(), formattedValue);
                    }
                    return parsedRange;
                }
            };
        }

        @Override
        public String typeName() {
            return rangeType.name;
        }

        public DateFormatter dateTimeFormatter() {
            return dateTimeFormatter;
        }

        protected DateMathParser dateMathParser() {
            return dateMathParser;
        }

        @Override
        public DocValueFormat docValueFormat(String format, ZoneId timeZone) {
            if (rangeType == RangeType.DATE) {
                DateFormatter dateTimeFormatter = this.dateTimeFormatter;
                if (format != null) {
                    dateTimeFormatter = DateFormatter.forPattern(format).withLocale(dateTimeFormatter.locale());
                }
                if (timeZone == null) {
                    timeZone = ZoneOffset.UTC;
                }
                // the resolution here is always set to milliseconds, as aggregations use this formatter mainly and those are always in
                // milliseconds. The only special case here is docvalue fields, which are handled somewhere else
                return new DocValueFormat.DateTime(dateTimeFormatter, timeZone, DateFieldMapper.Resolution.MILLISECONDS);
            }
            return super.docValueFormat(format, timeZone);
        }

        @Override
        public Query termQuery(Object value, SearchExecutionContext context) {
            return rangeQuery(value, value, true, true, ShapeRelation.INTERSECTS, null, null, context);
        }

        @Override
        public Query rangeQuery(
            Object lowerTerm,
            Object upperTerm,
            boolean includeLower,
            boolean includeUpper,
            ShapeRelation relation,
            ZoneId timeZone,
            DateMathParser parser,
            SearchExecutionContext context
        ) {
            failIfNotIndexed();
            if (parser == null) {
                parser = dateMathParser();
            }
            return rangeType.rangeQuery(
                name(),
                hasDocValues(),
                lowerTerm,
                upperTerm,
                includeLower,
                includeUpper,
                relation,
                timeZone,
                parser,
                context
            );
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            if (hasDocValues() == false) {
                return ConstantNull.INSTANCE;
            }
            return switch (rangeType) {
                case DATE -> new DateRangeDocValuesLoader(name());
                case DOUBLE -> new DoubleRangeDocValuesLoader(name());
                case INTEGER, LONG, FLOAT, IP -> throw new UnsupportedOperationException(
                    "loading blocks is not supported for [" + rangeType.typeName() + "] fields"
                );
            };
        }
    }

    private final RangeType type;
    private final boolean index;
    private final boolean hasDocValues;
    private final boolean store;
    private final Explicit<Boolean> coerce;

    private RangeFieldMapper(
        String simpleName,
        MappedFieldType mappedFieldType,
        BuilderParams builderParams,
        RangeType type,
        Builder builder
    ) {
        super(simpleName, mappedFieldType, builderParams);
        this.type = type;
        this.index = builder.index.getValue();
        this.hasDocValues = builder.hasDocValues.getValue();
        this.store = builder.store.getValue();
        this.coerce = builder.coerce.getValue();
    }

    boolean coerce() {
        return coerce.value();
    }

    @Override
    public RangeFieldType fieldType() {
        return (RangeFieldType) super.fieldType();
    }

    @Override
    protected String contentType() {
        return fieldType().typeName();
    }

    @Override
    protected boolean supportsParsingObject() {
        return true;
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        XContentParser parser = context.parser();
        if (parser.currentToken() == XContentParser.Token.VALUE_NULL) {
            return;
        }

        Range range = parseRange(parser);
        context.doc()
            .addAll(
                fieldType().rangeType.createFields(context, fullPath(), range, index, hasDocValues, store, fieldType().keepArrayOrder())
            );

        if (hasDocValues == false && (index || store)) {
            context.addToFieldNames(fieldType().name());
        }
    }

    private Range parseRange(XContentParser parser) throws IOException {
        final XContentParser.Token start = parser.currentToken();
        if (fieldType().rangeType == RangeType.IP && start == XContentParser.Token.VALUE_STRING) {
            return parseIpRangeFromCidr(parser);
        }

        if (start != XContentParser.Token.START_OBJECT) {
            throw new DocumentParsingException(
                parser.getTokenLocation(),
                "error parsing field [" + fullPath() + "], expected an object but got " + parser.currentName()
            );
        }

        RangeFieldType fieldType = fieldType();
        RangeType rangeType = fieldType.rangeType;
        String fieldName = null;
        Object parsedFrom = null;
        Object parsedTo = null;
        boolean includeFrom = DEFAULT_INCLUDE_LOWER;
        boolean includeTo = DEFAULT_INCLUDE_UPPER;
        XContentParser.Token token;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                fieldName = parser.currentName();
            } else {
                if (fieldName.equals(GT_FIELD.getPreferredName())) {
                    includeFrom = false;
                    if (parser.currentToken() != XContentParser.Token.VALUE_NULL) {
                        parsedFrom = rangeType.parseFrom(fieldType, parser, coerce.value(), includeFrom);
                    }
                } else if (fieldName.equals(GTE_FIELD.getPreferredName())) {
                    includeFrom = true;
                    if (parser.currentToken() != XContentParser.Token.VALUE_NULL) {
                        parsedFrom = rangeType.parseFrom(fieldType, parser, coerce.value(), includeFrom);
                    }
                } else if (fieldName.equals(LT_FIELD.getPreferredName())) {
                    includeTo = false;
                    if (parser.currentToken() != XContentParser.Token.VALUE_NULL) {
                        parsedTo = rangeType.parseTo(fieldType, parser, coerce.value(), includeTo);
                    }
                } else if (fieldName.equals(LTE_FIELD.getPreferredName())) {
                    includeTo = true;
                    if (parser.currentToken() != XContentParser.Token.VALUE_NULL) {
                        parsedTo = rangeType.parseTo(fieldType, parser, coerce.value(), includeTo);
                    }
                } else {
                    throw new DocumentParsingException(
                        parser.getTokenLocation(),
                        "error parsing field [" + fullPath() + "], with unknown parameter [" + fieldName + "]"
                    );
                }
            }
        }

        Object from = parsedFrom != null ? parsedFrom : rangeType.defaultFrom(includeFrom);
        Object to = parsedTo != null ? parsedTo : rangeType.defaultTo(includeTo);

        return new Range(rangeType, from, to, includeFrom, includeTo);
    }

    private static Range parseIpRangeFromCidr(final XContentParser parser) throws IOException {
        final InetAddresses.IpRange range = InetAddresses.parseIpRangeFromCidr(parser.text());
        return new Range(RangeType.IP, range.lowerBound(), range.upperBound(), true, true);
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        if (hasDocValues) {
            return new SyntheticSourceSupport.Native(() -> new BinaryDocValuesSyntheticFieldLoader(fullPath()) {
                @Override
                protected void writeValue(XContentBuilder b, BytesRef value) throws IOException {
                    List<Range> ranges = type.decodeRanges(value);

                    switch (ranges.size()) {
                        case 0:
                            return;
                        case 1:
                            b.field(leafName());
                            ranges.get(0).toXContent(b, fieldType().dateTimeFormatter);
                            break;
                        default:
                            b.startArray(leafName());
                            for (var range : ranges) {
                                range.toXContent(b, fieldType().dateTimeFormatter);
                            }
                            b.endArray();
                    }
                }
            });
        }

        return super.syntheticSourceSupport();
    }

    /** Reads binary encoded ranges sorted and deduplicated, whatever order the index stored them in. */
    private static final class SortedRangesBinaryDocValues extends FilterBinaryDocValues {
        private final RangeType rangeType;

        SortedRangesBinaryDocValues(BinaryDocValues in, RangeType rangeType) {
            super(in);
            this.rangeType = rangeType;
        }

        @Override
        public BytesRef binaryValue() throws IOException {
            return BinaryRangeUtil.sortAndDedupEncodedRanges(in.binaryValue(), rangeType.lengthType);
        }
    }

    /**
     * Formats the binary encoded ranges of a document as one {@code {"gte": ..., "lte": ...}} map per range, which is what
     * {@code docvalue_fields} returns for range fields.
     */
    private static final class RangeFormattedDocValues implements FormattedDocValues {
        private final SortableBinaryDocValues values;
        private final RangeType rangeType;
        private final DocValueFormat format;
        private List<Range> ranges = List.of();
        private int index;

        RangeFormattedDocValues(SortableBinaryDocValues values, RangeType rangeType, DocValueFormat format) {
            this.values = values;
            this.rangeType = rangeType;
            this.format = format;
        }

        @Override
        public boolean advanceExact(int docId) throws IOException {
            if (values.advanceExact(docId) == false) {
                return false;
            }
            // Range fields store all ranges of a document in a single binary doc value.
            assert values.docValueCount() == 1 : "expected a single binary doc value per document";
            ranges = rangeType.decodeRanges(values.nextValue());
            index = 0;
            return true;
        }

        @Override
        public int docValueCount() {
            return ranges.size();
        }

        @Override
        public Object nextValue() {
            return ranges.get(index++).toDocValueMap(format);
        }

        @Override
        public DocIdSetIterator docIdIterator() {
            return values.docIdIterator();
        }
    }

    /** Class defining a range */
    public static class Range {
        RangeType type;
        Object from;
        Object to;
        private final boolean includeFrom;
        private final boolean includeTo;

        public Range(RangeType type, Object from, Object to, boolean includeFrom, boolean includeTo) {
            this.type = type;
            this.from = from;
            this.to = to;
            this.includeFrom = includeFrom;
            this.includeTo = includeTo;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Range range = (Range) o;
            return includeFrom == range.includeFrom
                && includeTo == range.includeTo
                && type == range.type
                && from.equals(range.from)
                && to.equals(range.to);
        }

        @Override
        public int hashCode() {
            return Objects.hash(type, from, to, includeFrom, includeTo);
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append(includeFrom ? '[' : '(');
            Object f = includeFrom || from.equals(type.minValue()) ? from : type.nextDown(from);
            Object t = includeTo || to.equals(type.maxValue()) ? to : type.nextUp(to);
            sb.append(type == RangeType.IP ? InetAddresses.toAddrString((InetAddress) f) : f.toString());
            sb.append(" : ");
            sb.append(type == RangeType.IP ? InetAddresses.toAddrString((InetAddress) t) : t.toString());
            sb.append(includeTo ? ']' : ')');
            return sb.toString();
        }

        public Object getFrom() {
            return from;
        }

        public Object getTo() {
            return to;
        }

        /**
         * Renders this range as returned by {@code docvalue_fields}: a map with {@code gte} and {@code lte} keys, matching the object
         * form used in {@code _source} and synthetic source. An unbounded side is rendered as {@code null}, like {@link #toXContent}.
         * Ranges decoded from doc values are always inclusive on both sides, which is why only {@code gte} and {@code lte} are used.
         * Bound values go through {@link RangeType#formatValue} so they have the same types as the {@code fields} API returns; dates
         * are formatted with the {@link DocValueFormat} so that the {@code format} of a {@code docvalue_fields} request is honoured.
         */
        public Map<String, Object> toDocValueMap(DocValueFormat format) {
            assert includeFrom && includeTo : "ranges decoded from doc values are always inclusive";
            Map<String, Object> map = new LinkedHashMap<>(2);
            map.put("gte", from.equals(type.minValue()) ? null : formatDocValueBound(from, format));
            map.put("lte", to.equals(type.maxValue()) ? null : formatDocValueBound(to, format));
            return map;
        }

        private Object formatDocValueBound(Object value, DocValueFormat format) {
            if (type == RangeType.DATE) {
                return format.format((long) value);
            }
            return type.formatValue(value, null);
        }

        public XContentBuilder toXContent(XContentBuilder builder, DateFormatter dateFormatter) throws IOException {
            builder.startObject();

            // Default range bounds for double and float ranges
            // are infinities which are not valid inputs for range field.
            // As such it is not possible to specify them manually,
            // and they must come from defaults kicking in
            // when the bound is null or not present.
            // Therefore, range should be represented in that way in source too
            // to enable reindexing.
            //
            // We apply this logic to all range types for consistency.
            if (from.equals(type.minValue())) {
                assert includeFrom : "Range bounds were not properly adjusted during parsing";
                // Null value which will be parsed as a default
                builder.nullField("gte");
            } else {
                if (includeFrom) {
                    builder.field("gte");
                } else {
                    builder.field("gt");
                }
                var valueWithAdjustment = includeFrom ? from : type.nextDown(from);
                builder.value(type.formatValue(valueWithAdjustment, dateFormatter));
            }

            if (to.equals(type.maxValue())) {
                assert includeTo : "Range bounds were not properly adjusted during parsing";
                // Null value which will be parsed as a default
                builder.nullField("lte");
            } else {
                if (includeTo) {
                    builder.field("lte");
                } else {
                    builder.field("lt");
                }
                var valueWithAdjustment = includeTo ? to : type.nextUp(to);
                builder.value(type.formatValue(valueWithAdjustment, dateFormatter));
            }

            builder.endObject();

            return builder;
        }
    }

    /** All the ranges of a document's range field, encoded into a single binary doc value. */
    abstract static class BinaryRangesDocValuesField extends CustomDocValuesField {

        protected final RangeType rangeType;

        private BinaryRangesDocValuesField(String name, RangeType rangeType) {
            super(name);
            this.rangeType = rangeType;
        }

        /**
         * A field holding {@code range}, which keeps the ranges added later in source order with duplicates when
         * {@code keepArrayOrder} is set, and otherwise sorts and deduplicates them.
         */
        static BinaryRangesDocValuesField create(String name, Range range, RangeType rangeType, boolean keepArrayOrder) {
            BinaryRangesDocValuesField field = keepArrayOrder ? new InOrder(name, rangeType) : new Unique(name, rangeType);
            field.add(range);
            return field;
        }

        abstract void add(Range range);

        protected abstract BytesRef encode() throws IOException;

        @Override
        public BytesRef binaryValue() {
            try {
                return encode();
            } catch (IOException e) {
                throw new ElasticsearchException("failed to encode ranges", e);
            }
        }

        /** Sorts and deduplicates the ranges, as every index other than a strict columnar one stores them. */
        private static final class Unique extends BinaryRangesDocValuesField {
            private final Set<Range> ranges = new HashSet<>();

            Unique(String name, RangeType rangeType) {
                super(name, rangeType);
            }

            @Override
            void add(Range range) {
                ranges.add(range);
            }

            @Override
            protected BytesRef encode() throws IOException {
                return rangeType.encodeRanges(ranges);
            }
        }

        /** Keeps the ranges in source order with duplicates, as strict columnar indices store them. */
        private static final class InOrder extends BinaryRangesDocValuesField {
            private final List<Range> ranges = new ArrayList<>();

            InOrder(String name, RangeType rangeType) {
                super(name, rangeType);
            }

            @Override
            void add(Range range) {
                ranges.add(range);
            }

            @Override
            protected BytesRef encode() throws IOException {
                return rangeType.encodeRangesInOrder(ranges);
            }
        }
    }
}
