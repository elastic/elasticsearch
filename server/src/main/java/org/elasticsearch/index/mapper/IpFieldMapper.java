/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.network.CIDRUtils;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnBuilder.CollisionPolicy;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfColumnTransforms;
import org.elasticsearch.escf.LuceneBinaryColumn;
import org.elasticsearch.escf.LuceneLongColumn;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.codec.columnar.ColumnarDocValuesFormatSelector;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.plain.BytesBinaryIndexFieldData;
import org.elasticsearch.index.fielddata.plain.SortedSetOrdinalsIndexFieldData;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromBinaryBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromBinaryMultiSeparateCountBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromOrdsBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.fn.MvMaxBytesRefsFromBinaryBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.fn.MvMaxBytesRefsFromOrdsBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.fn.MvMinBytesRefsFromBinaryBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.fn.MvMinBytesRefsFromOrdsBlockLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.lucene.queries.BinaryDocValuesQueries;
import org.elasticsearch.lucene.queries.ScanningBinaryDocValuesRangeQuery;
import org.elasticsearch.lucene.queries.ScanningBinaryDocValuesTermInSetQuery;
import org.elasticsearch.lucene.queries.XSortedSetDocValuesRangeQuery;
import org.elasticsearch.script.IpFieldScript;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptCompiler;
import org.elasticsearch.script.field.IpDocValuesField;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.search.lookup.FieldValues;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentString;

import java.io.IOException;
import java.net.InetAddress;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;

import static org.elasticsearch.index.mapper.FieldArrayContext.getOffsetsFieldName;
import static org.elasticsearch.index.mapper.FieldMapper.Parameter.useTimeSeriesDocValuesSkippers;
import static org.elasticsearch.index.mapper.IpPrefixAutomatonUtil.buildIpPrefixAutomaton;

/**
 * A {@link FieldMapper} for ip addresses.
 */
public class IpFieldMapper extends FieldMapper {

    private static final DeprecationLogger DEPRECATION_LOGGER = DeprecationLogger.getLogger(IpFieldMapper.class);

    public static final String CONTENT_TYPE = "ip";

    /**
     * The Lucene field type for SORTED_SET ip doc values without a skip index.
     * Used when {@code IndexType.hasDocValuesSkipper()} is {@code false}.
     */
    private static final IndexableFieldType SORTED_SET_DV_FIELD_TYPE = SortedSetDocValuesField.TYPE;

    /**
     * The Lucene field type for SORTED_SET ip doc values with a RANGE skip index.
     * Derived from a sentinel field — do <em>not</em> hand-roll a {@link org.apache.lucene.document.FieldType}
     * here; the compatibility harness compares frozen {@link org.apache.lucene.document.FieldType} instances
     * via {@code equals()}, which includes {@link org.apache.lucene.index.DocValuesSkipIndexType}.
     */
    private static final IndexableFieldType SORTED_SET_DV_SKIPPER_FIELD_TYPE = SortedSetDocValuesField.indexedField(
        "_sentinel",
        new BytesRef()
    ).fieldType();

    private static IpFieldMapper toType(FieldMapper in) {
        return (IpFieldMapper) in;
    }

    public static final class Builder extends FieldMapper.DimensionBuilder {

        private final Parameter<Boolean> indexed;
        private final DocValuesParameter docValuesParameters;
        private final Parameter<Boolean> stored = Parameter.storeParam(false);

        private final Parameter<Boolean> ignoreMalformed;
        private final Parameter<String> nullValue = Parameter.stringParam("null_value", false, null).acceptsNull();

        private final Parameter<Script> script = Parameter.scriptParam();
        private final Parameter<OnScriptError> onScriptErrorParam = Parameter.onScriptErrorParam(script);

        private final Parameter<Map<String, String>> meta = Parameter.metaParam();
        private final Parameter<Boolean> dimension;

        private final ScriptCompiler scriptCompiler;
        private final IndexSettings indexSettings;

        private boolean arrayOrderBinaryDocValues;

        public Builder(String name, ScriptCompiler scriptCompiler, IndexSettings indexSettings) {
            super(name);
            this.indexSettings = indexSettings;
            this.scriptCompiler = Objects.requireNonNull(scriptCompiler);
            this.ignoreMalformed = Parameter.boolParam("ignore_malformed", true, IGNORE_MALFORMED_SETTING.get(indexSettings.getSettings()));
            this.script.precludesParameters(nullValue, ignoreMalformed);

            this.docValuesParameters = DocValuesParameter.of(
                DocValuesParameter.defaultValues(
                    indexSettings,
                    DocValuesParameter.Values.ENABLED_LOW_CARDINALITY,
                    DocValuesParameter.Values.Cardinality.HIGH
                ),
                indexSettings
            );

            this.dimension = TimeSeriesParams.dimensionParam(() -> docValuesParameters.get().enabled());
            this.indexed = Parameter.indexParam(indexSettings, dimension);
            addScriptValidation(script, indexed, () -> docValuesParameters.getValue().enabled());
        }

        Builder nullValue(String nullValue) {
            this.nullValue.setValue(nullValue);
            return this;
        }

        public Builder dimension(boolean dimension) {
            this.dimension.setValue(dimension);
            return this;
        }

        private InetAddress parseNullValue() {
            String nullValueAsString = nullValue.getValue();
            if (nullValueAsString == null) {
                return null;
            }
            try {
                return InetAddresses.forString(nullValueAsString);
            } catch (Exception e) {
                if (indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.V_8_0_0)) {
                    throw new MapperParsingException("Error parsing [null_value] on field [" + leafName() + "]: " + e.getMessage(), e);
                } else {
                    DEPRECATION_LOGGER.warn(
                        DeprecationCategory.MAPPINGS,
                        "ip_mapper_null_field",
                        "Error parsing ["
                            + nullValue.getValue()
                            + "] as IP in [null_value] on field ["
                            + leafName()
                            + "]); [null_value] will be ignored"
                    );
                    return null;
                }
            }
        }

        private FieldValues<InetAddress> scriptValues() {
            if (this.script.get() == null) {
                return null;
            }
            IpFieldScript.Factory factory = scriptCompiler.compile(this.script.get(), IpFieldScript.CONTEXT);
            return factory == null
                ? null
                : (lookup, ctx, doc, consumer) -> factory.newFactory(leafName(), script.get().getParams(), lookup, OnScriptError.FAIL)
                    .newInstance(ctx)
                    .runForDoc(doc, consumer);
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
                script,
                onScriptErrorParam,
                meta,
                dimension };
        }

        private IndexType indexType() {
            if (indexSettings.getIndexVersionCreated().isLegacyIndexVersion()) {
                return IndexType.archivedPoints(docValuesParameters.get().enabled());
            }
            if (usesBinaryDocValues()) {
                // Disable skippers if using binary doc values
                return IndexType.points(indexed.get(), true);
            }
            if (timeSeriesSkippersHonorIndexAndDocValues(indexSettings.getIndexVersionCreated()) == false
                && useTimeSeriesDocValuesSkippers(indexSettings, dimension.get())) {
                // NOTE: older time series indices ignored [index] and [doc_values], so their segments have skippers and no points
                return IndexType.skippers();
            }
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

        private static boolean timeSeriesSkippersHonorIndexAndDocValues(IndexVersion indexVersionCreated) {
            return indexVersionCreated.onOrAfter(IndexVersions.TIME_SERIES_IP_SKIPPERS_HONOR_INDEX_AND_DOC_VALUES)
                || indexVersionCreated.between(
                    IndexVersions.TIME_SERIES_IP_SKIPPERS_HONOR_INDEX_AND_DOC_VALUES_BACKPORT_9_5,
                    IndexVersions.COLUMNAR_DOC_VALUES_CODEC_FEATURE_FLAG
                )
                || indexVersionCreated.between(
                    IndexVersions.TIME_SERIES_IP_SKIPPERS_HONOR_INDEX_AND_DOC_VALUES_BACKPORT_9_4,
                    IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES
                );
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        private boolean usesBinaryDocValues() {
            var docValuesParams = docValuesParameters.getValue();
            return docValuesParams.enabled() && docValuesParams.cardinality() == DocValuesParameter.Values.Cardinality.HIGH;
        }

        /**
         * How this field frames its binary doc values, or {@code null} for sorted-set doc values. The ColumNAR codec stores
         * high-cardinality fields, with or without points; this is kept in step with {@link IpFieldMapper#columnarStringOptions()}.
         * Reads {@link #arrayOrderBinaryDocValues}, which {@link #build} settles first.
         */
        @Nullable
        private BinaryDocValuesFormat binaryFormat() {
            if (usesBinaryDocValues() == false) {
                return null;
            }
            if (ColumnarDocValuesFormatSelector.useColumnarCodec(indexSettings)
                && indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.COLUMNAR_IP_FIELD)) {
                return docValuesParameters.getValue().multiValue() ? BinaryDocValuesFormat.COLUMNAR_PAYLOAD : BinaryDocValuesFormat.PLAIN;
            }
            return arrayOrderBinaryDocValues ? BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL : BinaryDocValuesFormat.SEPARATE_COUNT;
        }

        @Override
        public IpFieldMapper build(MapperBuilderContext context) {
            if (inheritDimensionParameterFromParentObject(context)) {
                dimension.setValue(true);
            }
            hasScript = script.get() != null;
            onScriptError = onScriptErrorParam.getValue();

            String offsetsFieldName = getOffsetsFieldName(
                context,
                indexSettings.sourceKeepMode(),
                docValuesParameters.getValue().enabled(),
                stored.getValue(),
                this,
                indexSettings.getIndexVersionCreated(),
                IndexVersions.SYNTHETIC_SOURCE_STORE_ARRAYS_NATIVELY_IP,
                indexSettings.getMode().isStrictColumnar(),
                docValuesParameters.getValue().multiValue()
            );
            // High-cardinality (binary doc values) fields in strict columnar mode store their values in document order directly in the
            // binary doc values (ArrayOrderInlineNull) instead of recording a sidecar .offsets field; low-cardinality fields keep offsets.
            if (offsetsFieldName != null && usesBinaryDocValues() && indexSettings.getMode().isStrictColumnar()) {
                arrayOrderBinaryDocValues = true;
                offsetsFieldName = null;
            }
            final BinaryDocValuesFormat binaryFormat = binaryFormat();
            if (isColumnarFormat(binaryFormat)) {
                // The payload carries its own slot count and order, so there is no .offsets sidecar.
                offsetsFieldName = null;
            }
            boolean readInArrayOrder = offsetsFieldName != null
                && docValuesParameters.getValue().multiValue()
                && indexSettings.getMode().isStrictColumnar();
            return new IpFieldMapper(
                leafName(),
                new IpFieldType(
                    context.buildFullName(leafName()),
                    indexType(),
                    stored.getValue(),
                    parseNullValue(),
                    scriptValues(),
                    meta.getValue(),
                    dimension.getValue(),
                    context.isSourceSynthetic(),
                    usesBinaryDocValues(),
                    readInArrayOrder,
                    binaryFormat,
                    indexSettings.getIndexVersionCreated(),
                    docValuesParameters.getValue()
                ),
                builderParams(this, context),
                context.isSourceSynthetic(),
                this,
                offsetsFieldName
            );
        }

    }

    public static final TypeParser PARSER = createTypeParserWithLegacySupport(
        (n, c) -> new Builder(n, c.scriptCompiler(), c.getIndexSettings())
    );

    private static boolean isColumnarFormat(@Nullable BinaryDocValuesFormat format) {
        return format == BinaryDocValuesFormat.COLUMNAR_PAYLOAD || format == BinaryDocValuesFormat.PLAIN;
    }

    // The recorded value is the encoded (sortable) address; format it like the offsets-aware loader does.
    private static final CheckedBiConsumer<XContentBuilder, Comparable<?>, IOException> OFFSETS_FALLBACK = (b, v) -> {
        BytesRef formatted = convert((BytesRef) v);
        b.utf8Value(formatted.bytes, formatted.offset, formatted.length);
    };

    public static final class IpFieldType extends SimpleMappedFieldType {

        private final InetAddress nullValue;
        private final FieldValues<InetAddress> scriptValues;
        private final boolean isDimension;
        private final boolean isSyntheticSource;
        private final boolean hasPoints;
        private final boolean usesBinaryDocValues;
        private final boolean readInArrayOrder;
        @Nullable
        private final BinaryDocValuesFormat binaryFormat;
        private final IndexVersion indexVersion;
        private final DocValuesParameter.Values docValuesParams;

        public IpFieldType(
            String name,
            IndexType indexType,
            boolean stored,
            InetAddress nullValue,
            FieldValues<InetAddress> scriptValues,
            Map<String, String> meta,
            boolean isDimension,
            boolean isSyntheticSource,
            boolean usesBinaryDocValues,
            boolean readInArrayOrder,
            @Nullable BinaryDocValuesFormat binaryFormat,
            IndexVersion indexVersion,
            DocValuesParameter.Values docValuesParams
        ) {
            super(name, indexType, stored, meta);
            this.nullValue = nullValue;
            this.scriptValues = scriptValues;
            this.isDimension = isDimension;
            this.isSyntheticSource = isSyntheticSource;
            this.hasPoints = indexType.hasPoints();
            this.usesBinaryDocValues = usesBinaryDocValues;
            this.readInArrayOrder = readInArrayOrder;
            this.binaryFormat = binaryFormat;
            this.indexVersion = indexVersion;
            this.docValuesParams = docValuesParams;
        }

        @Override
        public boolean isStaticallySingleValued() {
            return scriptValues == null && docValuesParams != null && docValuesParams.multiValue() == false;
        }

        public IpFieldType(String name) {
            this(name, true, true);
        }

        public IpFieldType(String name, boolean isIndexed) {
            this(name, isIndexed, true);
        }

        public IpFieldType(String name, boolean isIndexed, boolean hasDocValues) {
            this(
                name,
                IndexType.points(isIndexed, hasDocValues),
                false,
                null,
                null,
                Collections.emptyMap(),
                false,
                false,
                false,
                false,
                null,
                IndexVersion.current(),
                null
            );
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public boolean isSearchable() {
            return hasPoints || hasDocValues();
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
        public boolean isDimension() {
            return isDimension;
        }

        @Override
        public boolean hasScriptValues() {
            return scriptValues != null;
        }

        public boolean usesBinaryDocValues() {
            return usesBinaryDocValues;
        }

        public boolean usesArrayOrderBinaryDocValues() {
            return binaryFormat == BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL;
        }

        /** Whether array elements are kept in document order inside the field's own binary doc values, with nulls. */
        public boolean storesArrayOrderInline() {
            return binaryFormat == BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL || binaryFormat == BinaryDocValuesFormat.COLUMNAR_PAYLOAD;
        }

        /** Which framing a reader of this field's binary doc values has to decode; {@code null} for sorted-set doc values. */
        @Nullable
        public BinaryDocValuesFormat binaryFormat() {
            return binaryFormat;
        }

        private static InetAddress parse(Object value) {
            if (value instanceof InetAddress) {
                return (InetAddress) value;
            } else {
                if (value instanceof BytesRef) {
                    value = ((BytesRef) value).utf8ToString();
                }
                return InetAddresses.forString(value.toString());
            }
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            if (format != null) {
                throw new IllegalArgumentException("Field [" + name() + "] of type [" + typeName() + "] doesn't support formats.");
            }
            if (scriptValues != null) {
                return FieldValues.valueFetcher(scriptValues, v -> InetAddresses.toAddrString((InetAddress) v), context);
            }
            return new SourceValueFetcher(name(), context, nullValue) {
                @Override
                protected Object parseSourceValue(Object value) {
                    InetAddress address;
                    if (value instanceof InetAddress) {
                        address = (InetAddress) value;
                    } else {
                        address = InetAddresses.forString(value.toString());
                    }
                    return InetAddresses.toAddrString(address);
                }
            };
        }

        @Override
        public Query termQuery(Object value, @Nullable SearchExecutionContext context) {
            failIfNotIndexedNorDocValuesFallback(context);
            Query query;
            if (value instanceof InetAddress) {
                query = InetAddressPoint.newExactQuery(name(), (InetAddress) value);
            } else {
                if (value instanceof BytesRef) {
                    value = ((BytesRef) value).utf8ToString();
                }
                String term = value.toString();
                if (term.contains("/")) {
                    final Tuple<InetAddress, Integer> cidr = InetAddresses.parseCidr(term);
                    query = InetAddressPoint.newPrefixQuery(name(), cidr.v1(), cidr.v2());
                } else {
                    InetAddress address = InetAddresses.forString(term);
                    query = InetAddressPoint.newExactQuery(name(), address);
                }
            }
            if (hasPoints) {
                if (hasDocValues()) {
                    return convertToIndexOrDocValuesQuery(query, usesBinaryDocValues, binaryFormat, context);
                }
                return query;
            } else {
                return convertToDocValuesQuery(query, usesBinaryDocValues, binaryFormat, context);
            }
        }

        static Query convertToIndexOrDocValuesQuery(
            Query query,
            boolean usesBinaryDocValues,
            @Nullable BinaryDocValuesFormat binaryFormat,
            SearchExecutionContext context
        ) {
            assert query instanceof PointRangeQuery;
            return new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query, usesBinaryDocValues, binaryFormat, context));
        }

        static Query convertToDocValuesQuery(
            Query query,
            boolean usesBinaryDocValues,
            @Nullable BinaryDocValuesFormat binaryFormat,
            SearchExecutionContext context
        ) {
            assert query instanceof PointRangeQuery;
            PointRangeQuery pointRangeQuery = (PointRangeQuery) query;

            final String field = pointRangeQuery.getField();
            final BytesRef lower = new BytesRef(pointRangeQuery.getLowerPoint());
            final BytesRef upper = new BytesRef(pointRangeQuery.getUpperPoint());

            if (usesBinaryDocValues) {
                if (isColumnarFormat(binaryFormat)) {
                    final BinaryDocValuesQueries queries = BinaryDocValuesQueries.forFormat(binaryFormat);
                    return lower.equals(upper) ? queries.term(field, lower) : queries.range(field, lower, upper, true, true);
                }
                return new ScanningBinaryDocValuesRangeQuery(
                    field,
                    lower,
                    upper,
                    binaryFormat == BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL
                        ? BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL
                        : BinaryDocValuesFormat.SEPARATE_COUNT
                );
            } else {
                return XSortedSetDocValuesRangeQuery.newSlowRangeQuery(field, lower, upper, true, true);
            }
        }

        @Override
        public Query termsQuery(Collection<?> values, SearchExecutionContext context) {
            failIfNotIndexedNorDocValuesFallback(context);
            if (hasPoints == false) {
                return docValuesTermsQuery(values, context);
            }
            InetAddress[] addresses = new InetAddress[values.size()];
            int i = 0;
            for (Object value : values) {
                InetAddress address;
                if (value instanceof InetAddress) {
                    address = (InetAddress) value;
                } else {
                    if (value instanceof BytesRef) {
                        value = ((BytesRef) value).utf8ToString();
                    }
                    if (value.toString().contains("/")) {
                        // the `terms` query contains some prefix queries, so we cannot create a set query
                        // and need to fall back to a disjunction of `term` queries
                        return super.termsQuery(values, context);
                    }
                    address = InetAddresses.forString(value.toString());
                }
                addresses[i++] = address;
            }
            return InetAddressPoint.newSetQuery(name(), addresses);
        }

        private Query docValuesTermsQuery(Collection<?> values, SearchExecutionContext context) {
            List<BytesRef> encoded = new ArrayList<>(values.size());
            for (Object value : values) {
                InetAddress address;
                if (value instanceof InetAddress inetAddress) {
                    address = inetAddress;
                } else {
                    String term = value instanceof BytesRef bytesRef ? bytesRef.utf8ToString() : value.toString();
                    if (term.contains("/")) {
                        return super.termsQuery(values, context);
                    }
                    address = InetAddresses.forString(term);
                }
                encoded.add(new BytesRef(InetAddressPoint.encode(address)));
            }
            if (usesBinaryDocValues) {
                return new ScanningBinaryDocValuesTermInSetQuery(
                    name(),
                    encoded,
                    useArrayOrderBinaryDocValues ? BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL : BinaryDocValuesFormat.SEPARATE_COUNT
                );
            }
            return SortedSetDocValuesField.newSlowSetQuery(name(), encoded);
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
            return rangeQuery(lowerTerm, upperTerm, includeLower, includeUpper, (lower, upper) -> {
                Query query = InetAddressPoint.newRangeQuery(name(), lower, upper);
                if (hasPoints) {
                    if (hasDocValues()) {
                        return new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query, usesBinaryDocValues, binaryFormat, context));
                    } else {
                        return query;
                    }
                } else {
                    return convertToDocValuesQuery(query, usesBinaryDocValues, binaryFormat, context);
                }
            });
        }

        /**
         * Processes query bounds into {@code long}s and delegates the
         * provided {@code builder} to build a range query.
         */
        public static Query rangeQuery(
            Object lowerTerm,
            Object upperTerm,
            boolean includeLower,
            boolean includeUpper,
            BiFunction<InetAddress, InetAddress, Query> builder
        ) {
            InetAddress lower;
            if (lowerTerm == null) {
                lower = InetAddressPoint.MIN_VALUE;
            } else {
                lower = parse(lowerTerm);
                if (includeLower == false) {
                    if (lower.equals(InetAddressPoint.MAX_VALUE)) {
                        return Queries.NO_DOCS_INSTANCE;
                    }
                    lower = InetAddressPoint.nextUp(lower);
                }
            }

            InetAddress upper;
            if (upperTerm == null) {
                upper = InetAddressPoint.MAX_VALUE;
            } else {
                upper = parse(upperTerm);
                if (includeUpper == false) {
                    if (upper.equals(InetAddressPoint.MIN_VALUE)) {
                        return Queries.NO_DOCS_INSTANCE;
                    }
                    upper = InetAddressPoint.nextDown(upper);
                }
            }

            return builder.apply(lower, upper);
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            if (hasDocValues() && (blContext.fieldExtractPreference() != FieldExtractPreference.STORED || isSyntheticSource)) {
                BlockLoaderFunctionConfig cfg = blContext.blockLoaderFunctionConfig();
                if (cfg == null) {
                    if (usesBinaryDocValues) {
                        if (binaryFormat != BinaryDocValuesFormat.COLUMNAR_PAYLOAD
                            && docValuesParams != null
                            && docValuesParams.multiValue() == false) {
                            // Single-valued binary doc values are written as plain (no separate counts column), so read them as plain.
                            // A COLUMNAR_PAYLOAD carries its count in the blob and uses the multi-valued reader.
                            return new BytesRefsFromBinaryBlockLoader(name());
                        }
                        return new BytesRefsFromBinaryMultiSeparateCountBlockLoader(name(), binaryFormat());
                    } else {
                        return new BytesRefsFromOrdsBlockLoader(name(), blContext.ordinalsByteSize(), readInArrayOrder);
                    }
                }
                return switch (cfg.function()) {
                    case MV_MAX -> usesBinaryDocValues
                        ? new MvMaxBytesRefsFromBinaryBlockLoader(name(), binaryFormat)
                        : new MvMaxBytesRefsFromOrdsBlockLoader(name(), blContext.ordinalsByteSize());
                    case MV_MIN -> usesBinaryDocValues
                        ? new MvMinBytesRefsFromBinaryBlockLoader(name(), binaryFormat)
                        : new MvMinBytesRefsFromOrdsBlockLoader(name(), blContext.ordinalsByteSize());
                    default -> throw new UnsupportedOperationException("unknown fusion config [" + cfg.function() + "]");
                };
            }
            if (blContext.blockLoaderFunctionConfig() != null) {
                throw new UnsupportedOperationException("function fusing only supported for doc values");
            }
            if (isStored()) {
                return new BlockStoredFieldsReader.BytesFromBytesRefsBlockLoader(name());
            }

            // columnar_stored pre-builds _source as a single blob; skip the per-field fallback loader.
            // Multi fields don't have fallback synthetic source.
            if (isSyntheticSource && blContext.mappingLookup().isSourceColumnarStored() == false && blContext.parentField(name()) == null) {
                return blockLoaderFromFallbackSyntheticSource(blContext);
            }
            // see #indexValue
            BlockSourceReader.LeafIteratorLookup lookup = hasDocValues() == false && hasPoints
                ? BlockSourceReader.lookupFromFieldNames(blContext.fieldNames(), name())
                : BlockSourceReader.lookupMatchingAll();
            return new BlockSourceReader.IpsBlockLoader(sourceValueFetcher(blContext), lookup);
        }

        @Override
        public boolean supportsBlockLoaderConfig(BlockLoaderFunctionConfig config, FieldExtractPreference preference) {
            if (hasDocValues() && (preference != FieldExtractPreference.STORED || isSyntheticSource)) {
                return switch (config.function()) {
                    case MV_MAX, MV_MIN -> true;
                    default -> false;
                };
            }
            return false;
        }

        private BlockLoader blockLoaderFromFallbackSyntheticSource(BlockLoaderContext blContext) {
            var reader = new IpFallbackSyntheticSourceReader(nullValue);
            return new FallbackSyntheticSourceBlockLoader(
                reader,
                name(),
                IgnoredSourceFieldMapper.ignoredSourceFormat(blContext.indexSettings())
            ) {
                @Override
                public Builder builder(BlockFactory factory, int expectedCount) {
                    return factory.bytesRefs(expectedCount);
                }
            };
        }

        private SourceValueFetcher sourceValueFetcher(BlockLoaderContext blContext) {
            return new SourceValueFetcher(blContext.sourcePaths(name()), nullValue, blContext.indexSettings().getIgnoredSourceFormat()) {
                @Override
                public InetAddress parseSourceValue(Object value) {
                    return parse(value);
                }
            };
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            failIfNoDocValues();
            if (usesBinaryDocValues) {
                // Binary doc values carry no sorted-set ordinals, so ordinals-based fielddata would silently read nothing; read the binary
                // column directly (array-order aware when values are stored in document order via ArrayOrderInlineNull).
                return new BytesBinaryIndexFieldData.Builder(
                    name(),
                    CoreValuesSourceType.IP,
                    IpDocValuesField::new,
                    indexVersion,
                    binaryFormat()
                );
            }
            return new SortedSetOrdinalsIndexFieldData.Builder(name(), CoreValuesSourceType.IP, IpDocValuesField::new);
        }

        @Override
        public Object valueForDisplay(Object value) {
            if (value == null) {
                return null;
            }
            return DocValueFormat.IP.format((BytesRef) value);
        }

        @Override
        public DocValueFormat docValueFormat(@Nullable String format, ZoneId timeZone) {
            checkNoFormat(format);
            checkNoTimeZone(timeZone);
            return DocValueFormat.IP;
        }

        @Override
        public TermsEnum getTerms(IndexReader reader, String prefix, boolean caseInsensitive, String searchAfter) throws IOException {

            Terms terms = null;
            // terms_enum for ip only works if doc values are enabled
            if (hasDocValues()) {
                terms = SortedSetDocValuesTerms.getTerms(reader, name());
            }
            if (terms == null) {
                // Field does not exist on this shard.
                return null;
            }
            BytesRef searchBytes = searchAfter == null ? null : new BytesRef(InetAddressPoint.encode(InetAddress.getByName(searchAfter)));
            CompiledAutomaton prefixAutomaton = buildIpPrefixAutomaton(prefix);

            if (prefixAutomaton.type == CompiledAutomaton.AUTOMATON_TYPE.ALL) {
                TermsEnum result = terms.iterator();
                if (searchAfter != null) {
                    result = new SearchAfterTermsEnum(result, searchBytes);
                }
                return result;
            }
            return terms.intersect(prefixAutomaton, searchBytes);
        }
    }

    private final boolean indexed;
    private final DocValuesParameter.Values docValuesParameters;
    private final DocValuesFieldFactory dvFactory;
    private final boolean stored;
    private final boolean ignoreMalformed;
    private final boolean storeIgnored;
    private final boolean dimension;
    private final boolean writeDimensionRouting;

    private final InetAddress nullValue;

    private final IndexSettings indexSettings;
    private final FieldValues<InetAddress> scriptValues;

    private final String offsetsFieldName;

    private IpFieldMapper(
        String simpleName,
        MappedFieldType mappedFieldType,
        BuilderParams builderParams,
        boolean storeIgnored,
        Builder builder,
        String offsetsFieldName
    ) {
        super(simpleName, mappedFieldType, builderParams);
        this.indexed = builder.indexed.getValue();
        this.docValuesParameters = builder.docValuesParameters.getValue();
        this.dvFactory = new DocValuesFieldFactory(
            docValuesParameters.multiValue(),
            fieldType().indexType.hasDocValuesSkipper(),
            builder.indexSettings.getIndexVersionCreated()
        );
        this.stored = builder.stored.getValue();
        this.ignoreMalformed = builder.ignoreMalformed.getValue();
        this.nullValue = builder.parseNullValue();
        this.scriptValues = builder.scriptValues();
        this.dimension = builder.dimension.getValue();
        this.writeDimensionRouting = this.dimension
            && builder.indexSettings.getIndexRouting() instanceof IndexRouting.ExtractFromSource efs
            && efs.extractDimensionsWhileMapping();
        this.storeIgnored = storeIgnored;
        this.offsetsFieldName = offsetsFieldName;
        this.indexSettings = builder.indexSettings;
    }

    @Override
    public boolean ignoreMalformed() {
        return ignoreMalformed;
    }

    public DocValuesParameter.Values docValuesParameters() {
        return docValuesParameters;
    }

    @Override
    protected boolean shouldEnforceSingleValue(XContentParser.Token token) {
        return docValuesParameters.multiValue() == false && (token != XContentParser.Token.VALUE_NULL || nullValue != null);
    }

    /** A {@code null} element is a value only when {@code null_value} replaces it. */
    @Override
    protected boolean nullCountsAsValueBatch() {
        return nullValue != null;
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
    public IpFieldType fieldType() {
        return (IpFieldType) super.fieldType();
    }

    @Override
    public StringColumnOptions columnarStringOptions() {
        final BinaryDocValuesFormat format = fieldType().binaryFormat();
        if (format == null) {
            return null;
        }
        return switch (format) {
            case COLUMNAR_PAYLOAD -> StringColumnOptions.DEFAULT;
            case PLAIN -> StringColumnOptions.DEFAULT.withSingleValued(true);
            case SEPARATE_COUNT, ARRAY_ORDER_INLINE_NULL -> null;
        };
    }

    @Override
    public void recordEmptyArrayInOrder(LuceneDocument doc) {
        // Like a dropped null element, an empty array leaves nothing for the field; see ColumnarNullPolicy.
        if (ColumnarNullPolicy.dropsNulls(indexSettings) == false) {
            super.recordEmptyArrayInOrder(doc);
        }
    }

    @Override
    protected String contentType() {
        return fieldType().typeName();
    }

    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        final IndexMode mode = indexSettings.getMode();
        // Points are emitted next to the doc values, so a field with points but no doc values is refused by supportsColumnarDocValues.
        return (mode.isStrictColumnar() || mode.isTsdb())
            && supportsColumnarDocValues(mode)
            && stored == false
            && hasScript() == false
            && copyTo().copyToFields().isEmpty()
            && getOffsetFieldName() == null
            && dimensionAllowsColumnarParse(fieldType(), writeDimensionRouting)
            && indexSettings.getIndexVersionCreated().isLegacyIndexVersion() == false;
    }

    /**
     * Returns true when this ip field's doc-values encoding is supported on the columnar batch path.
     * Accepts Lucene SORTED_SET doc values (any cardinality), inline array-order binary doc values,
     * and single-valued (multi_value=false) binary fields. Other combinations fall back to the row path.
     */
    @Override
    protected boolean shouldEnforceSingleValueBatch() {
        return docValuesParameters.multiValue() == false;
    }

    private boolean supportsColumnarDocValues(IndexMode mode) {
        if (fieldType().storesArrayOrderInline()) {
            return true;
        }

        if (fieldType().usesBinaryDocValues()) {
            // Binary doc values without inline array order: only single-valued is supported.
            return docValuesParameters.multiValue() == false;
        }

        // SORTED_SET doc values: the builder sets IndexType.skippers() whenever binary doc values are
        // disabled, which is the only path to SORTED_SET for ip fields. Reaching this branch outside
        // TSDB mode is unexpected (though technically harmless).
        assert mode.isTsdb() : "unexpected SORTED_SET ip field in mode " + mode;
        return fieldType().hasDocValues();
    }

    private static EscfColumnBuilder mergeStringColumn(BatchMappingContext ctx) {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.MERGE, ctx.recycler());
        b.lockScalar(EscfColumnKind.STRING);
        return b;
    }

    private static EscfColumnBuilder mergeLongColumn(BatchMappingContext ctx) {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.MERGE, ctx.recycler());
        b.lockScalar(EscfColumnKind.LONG);
        return b;
    }

    /** Encodes an IP address to the 16-byte InetAddressPoint sortable format, or returns {@code null} if it is not valid. */
    private static BytesRef tryEncodeIp(BytesRef utf8) {
        // Avoids the exception encodeAsIpv6 would build for every malformed value.
        final byte[] encoded = InetAddresses.tryEncodeAsIpv6(utf8.bytes, utf8.offset, utf8.length);
        return encoded == null ? null : new BytesRef(encoded);
    }

    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        if (fieldType().hasDocValues() == false) {
            return;
        }

        if (fieldType().storesArrayOrderInline()) {
            mapColumnBatchOrdered(ctx, source);
        } else {
            mapColumnBatchUnordered(ctx, source);
        }
    }

    /**
     * Maps a column batch preserving the original array element order. Used when the doc-values disk
     * format stores element positions inline (array-order binary doc values), so that round-trip
     * retrieval returns values in insertion order.
     */
    private void mapColumnBatchOrdered(BatchMappingContext ctx, EscfColumn source) {
        final int docCount = ctx.docCount();
        // retainValues=false: each value is encoded and appended to the document blob before the cursor
        // advances, so no value has to outlive the nextDoc() that moves past it.
        final EscfColumnTransforms.TypedUtf8Cursor cursor = EscfColumnTransforms.typedUtf8Cursor(source, false);
        // A columnar field's payload carries its own count, so it needs no companion column.
        final boolean columnar = fieldType().binaryFormat() == BinaryDocValuesFormat.COLUMNAR_PAYLOAD;
        try (
            EscfColumnBuilder binaryDvs = mergeStringColumn(ctx);
            EscfColumnBuilder dvCounts = columnar ? null : mergeLongColumn(ctx);
            // One point per valid value, in addition to the doc-values blob, as the row path adds one per value.
            EscfColumnBuilder points = fieldType().indexType.hasPoints() ? mergeStringColumn(ctx) : null;
            BatchMalformedValues malformed = ctx.malformedValues(this, storeIgnored)
        ) {
            // The 16-byte null-value substitute, or null when no null_value is configured.
            final BytesRef nullValueEncoded = nullValue != null ? new BytesRef(CIDRUtils.encode(nullValue.getAddress())) : null;

            int currentDoc = -1;
            // Each document's slots are appended into docBlob as they are read; the finished blob is handed
            // to binaryDvs.setString, which copies it out immediately, so the buffer is free to be rewritten.
            final BytesRefBuilder docBlob = columnar ? null : new BytesRefBuilder();
            final StringBinaryPayload.Builder payload = columnar ? new StringBinaryPayload.Builder() : null;
            int pos = 0;
            int docSlotCount = 0;
            // True when the current doc has at least one non-null slot; gates binary dv blob emission.
            boolean hasNonNull = false;
            final boolean dropsNulls = ColumnarNullPolicy.dropsNulls(indexSettings);

            while (true) {
                final int nextDoc = cursor.nextDoc();
                if (nextDoc != currentDoc) {
                    // Flush the completed doc's elements.
                    // All-null docs write counts (matching ArrayOrderInlineNull.recordNull) but no blob.
                    if (docSlotCount > 0 && columnar) {
                        // The payload keeps no null slots, so a document holding only nulls has no slot and never gets here.
                        final BytesRef blob = payload.build();
                        binaryDvs.setString(currentDoc, blob.bytes, blob.offset, blob.length);
                        payload.reset();
                        docSlotCount = 0;
                        hasNonNull = false;
                    } else if (docSlotCount > 0) {
                        dvCounts.setLong(currentDoc, docSlotCount);
                        if (hasNonNull) {
                            // All IP values are exactly InetAddressPoint.BYTES (16) bytes, so a single non-null
                            // slot is stored raw (no length prefix). Drop the prefix by starting after it.
                            final int length = docSlotCount == 1 ? InetAddressPoint.BYTES : pos;
                            binaryDvs.setString(currentDoc, docBlob.bytes(), pos - length, length);
                        }
                        pos = 0;
                        docSlotCount = 0;
                        hasNonNull = false;
                    }
                    if (nextDoc == DocIdSetIterator.NO_MORE_DOCS) {
                        break;
                    }
                    currentDoc = nextDoc;
                }

                BytesRef utf8Value = cursor.value();

                // Explicit JSON null: apply null_value substitution if configured; otherwise record a null doc-values slot (no ignore
                // check) for a null inside the field's own array, mirroring the row path's ArrayOrderInlineNull.recordNull. A bare
                // null is the field being absent and records nothing, as on the row path (see ColumnarNullPolicy). A columnar payload
                // records no null slot at all.
                if (utf8Value == null) {
                    if (nullValueEncoded != null) {
                        pos = appendSlot(payload, docBlob, pos, nullValueEncoded);
                        docSlotCount++;
                        hasNonNull = true;
                        if (points != null) {
                            points.setString(currentDoc, nullValueEncoded);
                        }
                    } else if (columnar == false && dropsNulls == false && source.isNull(currentDoc) == false) {
                        pos = appendSlot(payload, docBlob, pos, null);
                        docSlotCount++;
                        // hasNonNull stays false: null slots do not produce a binary dv blob.
                    }
                    continue;
                }

                // A malformed value takes no array-order slot.
                final BytesRef encoded = tryEncodeIp(utf8Value);
                if (encoded == null) {
                    malformed.record(currentDoc, cursor);
                    continue;
                }
                pos = appendSlot(payload, docBlob, pos, encoded);
                docSlotCount++;
                hasNonNull = true;
                if (points != null) {
                    points.setString(currentDoc, encoded);
                }
            }

            // Attach output columns. Binary-dv blob and counts are each emitted independently.
            // All-null docs emit counts but no binary blob, so binaryDvs and dvCounts are decoupled.
            // Both builders allocate from ctx.recycler() — register their output for release.
            if (binaryDvs.isEmpty() == false) {
                EscfColumnData binaryDvData = binaryDvs.finish(docCount);
                ctx.addColumn(LuceneBinaryColumn.of(binaryDvData, fieldType().name(), CustomDocValuesField.TYPE), binaryDvData);
            }
            if (dvCounts != null && dvCounts.isEmpty() == false) {
                EscfColumnData dvCountData = dvCounts.finish(docCount);
                ctx.addColumn(LuceneLongColumn.counts(dvCountData, fieldType().name()), dvCountData);
            }
            if (points != null && points.isEmpty() == false) {
                EscfColumnData pointsData = points.finish(docCount);
                ctx.addColumn(LuceneBinaryColumn.of(pointsData, fieldType().name(), ESInetAddressPoint.TYPE), pointsData);
            }
            malformed.emit();
        }
    }

    /** Appends a slot to a columnar payload, or to the inline-null blob; returns the blob's new position. */
    private static int appendSlot(
        @Nullable StringBinaryPayload.Builder payload,
        BytesRefBuilder docBlob,
        int pos,
        @Nullable BytesRef value
    ) {
        if (payload != null) {
            payload.appendSlot(value);
            return pos;
        }
        return MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.appendSlot(docBlob, pos, value);
    }

    /**
     * Maps a column batch without preserving array element order. Used for single-valued fields and for
     * {@code SORTED_SET} doc values (TSDB dimensions), where Lucene itself sorts and deduplicates values
     * per document. Supports both single-value and multi-value ({@code multi_value=true}) documents.
     */
    private void mapColumnBatchUnordered(BatchMappingContext ctx, EscfColumn source) {
        final int docCount = ctx.docCount();
        // retainValues=false: every value is consumed within one loop iteration, before the cursor advances.
        final EscfColumnTransforms.TypedUtf8Cursor cursor = EscfColumnTransforms.typedUtf8Cursor(source, false);
        // Select the output field type: binary doc values use BinaryDocValuesField.TYPE; SORTED_SET fields
        // select the skipper-backed variant when the index type carries a RANGE skip index (TSDB), otherwise
        // the plain SORTED_SET type. Do not hand-roll a FieldType — the compat harness compares frozen
        // FieldType instances via equals(), which includes DocValuesSkipIndexType.
        final IndexableFieldType dvFieldType = fieldType().usesBinaryDocValues()
            ? BinaryDocValuesField.TYPE
            : (fieldType().indexType.hasDocValuesSkipper() ? SORTED_SET_DV_SKIPPER_FIELD_TYPE : SORTED_SET_DV_FIELD_TYPE);
        // IP always re-encodes (no zero-copy shortcut), so the values builder is unconditional.
        try (EscfColumnBuilder values = mergeStringColumn(ctx); BatchMalformedValues malformed = ctx.malformedValues(this, storeIgnored)) {
            // The 16-byte null-value substitute, or null when no null_value is configured.
            final BytesRef nullValueEncoded = nullValue != null ? new BytesRef(CIDRUtils.encode(nullValue.getAddress())) : null;

            int currentDoc = -1;
            while (true) {
                final int nextDoc = cursor.nextDoc();
                if (nextDoc == DocIdSetIterator.NO_MORE_DOCS) {
                    break;
                }
                currentDoc = nextDoc;

                // multi_value=false is enforced earlier, in FieldMapper#mapColumnBatch.
                BytesRef utf8Value = cursor.value();
                if (utf8Value == null) {
                    if (nullValueEncoded != null) {
                        // substitute null with null_value
                        values.setString(currentDoc, nullValueEncoded);
                    }
                    // else null without null_value -> absent (row-path parity)
                    continue;
                }

                final BytesRef encoded = tryEncodeIp(utf8Value);
                if (encoded == null) {
                    malformed.record(currentDoc, cursor);
                    continue;
                }
                values.setString(currentDoc, encoded);
            }

            // Emit the doc-values column with the appropriate field type.
            // For SORTED_SET, a single LuceneBinaryColumn carries all features (the frozen fieldType already
            // encodes DocValuesType.SORTED_SET and the skip-index type). For binary doc values the column uses
            // BinaryDocValuesField.TYPE. No .counts sidecar is emitted for either case from this path; the
            // array-order path (mapColumnBatchOrdered) handles that for ArrayOrderInlineNull fields.
            // values allocates from ctx.recycler() — register its output for release.
            if (values.isEmpty() == false) {
                EscfColumnData valuesData = values.finish(docCount);
                ctx.addColumn(LuceneBinaryColumn.of(valuesData, fieldType().name(), dvFieldType), valuesData);
                if (fieldType().indexType.hasPoints()) {
                    // The values are already the 16-byte point encoding, one element per value as on the row path, so the same data
                    // backs the points column; it is registered for release once, above.
                    ctx.addColumn(LuceneBinaryColumn.of(valuesData, fieldType().name(), ESInetAddressPoint.TYPE));
                }
            }
            malformed.emit();
        }
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        ESInetAddressPoint address;
        XContentString value = context.parser().optimizedTextOrNull();
        try {
            address = value == null
                ? nullValue == null ? null : new ESInetAddressPoint(fieldType().name(), nullValue)
                : new ESInetAddressPoint(fieldType().name(), value);
        } catch (IllegalArgumentException e) {
            if (ignoreMalformed) {
                context.addIgnoredField(fieldType().name());
                if (storeIgnored) {
                    // Save a copy of the field so synthetic source can load it
                    FallbackPostMapper.captureMalformed(context, fullPath(), offsetsFieldName, docValuesParameters.multiValue());
                }
                return;
            } else {
                throw e;
            }
        }
        if (address != null) {
            indexValue(context, address);
        }
        if (fieldType().storesArrayOrderInline()) {
            // In-order path: non-null values are recorded in indexValue (in document order); here we record null slots so their position
            // is preserved. Non-null values record no slot here as they are already recorded above. A null that is not an element of
            // the field's own array has no position to preserve and is the field being absent; see ColumnarNullPolicy.
            if (address == null && ColumnarNullPolicy.keepsNullSlot(context)) {
                assert fieldType().binaryFormat() != BinaryDocValuesFormat.COLUMNAR_PAYLOAD : "a columnar payload keeps no null slots";
                MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordNull(context.doc(), fieldType().name());
            }
        } else if (FieldArrayContext.shouldRecordOffsets(context, offsetsFieldName, docValuesParameters.multiValue())) {
            if (address != null) {
                BytesRef sortableValue = address.binaryValue();
                context.getOffSetContext().recordOffset(offsetsFieldName, sortableValue, OFFSETS_FALLBACK);
            } else {
                context.getOffSetContext().recordNull(context, offsetsFieldName, OFFSETS_FALLBACK);
            }
        }
    }

    private void indexValue(DocumentParserContext context, ESInetAddressPoint address) {
        if (writeDimensionRouting) {
            context.getRoutingFields().addIp(fieldType().name(), address.getInetAddress());
        }
        LuceneDocument doc = context.doc();
        if (fieldType().indexType.hasPoints()) {
            doc.add(address);
        }
        if (fieldType().indexType.hasDocValues()) {
            if (fieldType().usesBinaryDocValues()) {
                assert fieldType().indexType.hasDocValuesSkipper() == false : "skippers are not supported for binary doc values";
                switch (fieldType().binaryFormat()) {
                    case COLUMNAR_PAYLOAD -> {
                        // The ColumNAR codec splits a document's values apart, so the count travels in the blob.
                        final MultiValuedBinaryDocValuesField.ValueOrdering ordering =
                            MultiValuedBinaryDocValuesField.ValueOrdering.UNSORTED;
                        if (context.isPartOfArray() == false) {
                            ColumnarBinaryDocValuesField.recordSingleValue(doc, fieldType().name(), address.binaryValue(), ordering);
                        } else {
                            ColumnarBinaryDocValuesField.recordValue(doc, fieldType().name(), address.binaryValue(), ordering);
                        }
                    }
                    case PLAIN -> doc.add(new BinaryDocValuesField(fieldType().name(), address.binaryValue()));
                    case ARRAY_ORDER_INLINE_NULL -> {
                        // In-order path: write the value into the field's own binary doc-values column directly, in document order.
                        if (context.isPartOfArray() == false) {
                            MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordSingleValue(
                                doc,
                                fieldType().name(),
                                address.binaryValue()
                            );
                        } else {
                            MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordValue(
                                doc,
                                fieldType().name(),
                                address.binaryValue()
                            );
                        }
                    }
                    case SEPARATE_COUNT -> dvFactory.addBinaryField(
                        doc,
                        fieldType().name(),
                        address.binaryValue(),
                        MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE
                    );
                }
            } else {
                dvFactory.addSortedField(doc, fieldType().name(), address.binaryValue());
            }
        } else if (stored || indexed) {
            context.addToFieldNames(fieldType().name());
        }
        if (stored) {
            doc.add(new StoredField(fieldType().name(), address.binaryValue()));
        }
    }

    @Override
    protected void indexScriptValues(
        SearchLookup searchLookup,
        LeafReaderContext readerContext,
        int doc,
        DocumentParserContext documentParserContext
    ) {
        this.scriptValues.valuesForDoc(
            searchLookup,
            readerContext,
            doc,
            value -> indexValue(documentParserContext, new ESInetAddressPoint(fieldType().name(), value))
        );
    }

    @Override
    public void doValidate(MappingLookup lookup) {
        if (dimension && null != lookup.nestedLookup().getNestedParent(fullPath())) {
            throw new IllegalArgumentException(
                TimeSeriesParams.TIME_SERIES_DIMENSION_PARAM + " can't be configured in nested field [" + fullPath() + "]"
            );
        }
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        if (docValuesParameters.enabled()) {
            return new SyntheticSourceSupport.Native(() -> {
                var layers = new ArrayList<CompositeSyntheticFieldLoader.Layer>(2);
                if (fieldType().usesBinaryDocValues() == false) {
                    if (offsetsFieldName != null) {
                        layers.add(
                            new SortedSetWithOffsetsDocValuesSyntheticFieldLoaderLayer(fullPath(), offsetsFieldName, IpFieldMapper::convert)
                        );
                    } else {
                        layers.add(new SortedSetDocValuesSyntheticFieldLoaderLayer(fullPath()) {
                            @Override
                            protected BytesRef convert(BytesRef value) {
                                return IpFieldMapper.convert(value);
                            }

                            @Override
                            protected BytesRef preserve(BytesRef value) {
                                // No need to copy because convert has made a deep copy
                                return value;
                            }
                        });
                    }
                } else {
                    switch (fieldType().binaryFormat()) {
                        case COLUMNAR_PAYLOAD -> layers.add(new ColumnarPayloadBinaryDocValuesSyntheticFieldLoaderLayer(fullPath()) {
                            @Override
                            protected void writeValue(XContentBuilder b, BytesRef value) throws IOException {
                                writeIp(b, value);
                            }
                        });
                        case ARRAY_ORDER_INLINE_NULL -> layers.add(
                            new ArrayOrderBinaryDocValuesSyntheticFieldLoaderLayer(fullPath(), IpFieldMapper::convert)
                        );
                        case PLAIN, SEPARATE_COUNT -> layers.add(
                            new BinaryDocValuesSyntheticFieldLoaderLayer(fullPath(), indexSettings.getIndexVersionCreated()) {
                                @Override
                                protected void writeValue(XContentBuilder b, BytesRef value) throws IOException {
                                    writeIp(b, value);
                                }
                            }
                        );
                    }
                }

                CompositeSyntheticFieldLoader.addFallbackLayers(layers, this, indexSettings);
                return new CompositeSyntheticFieldLoader(leafName(), fullPath(), layers);
            });
        }

        return super.syntheticSourceSupport();
    }

    private static void writeIp(XContentBuilder b, BytesRef value) throws IOException {
        BytesRef converted = convert(value);
        b.utf8Value(converted.bytes, converted.offset, converted.length);
    }

    static BytesRef convert(BytesRef value) {
        byte[] bytes = Arrays.copyOfRange(value.bytes, value.offset, value.offset + value.length);
        return new BytesRef(NetworkAddress.format(InetAddressPoint.decode(bytes)));
    }

    @Override
    public String getOffsetFieldName() {
        return offsetsFieldName;
    }

    @Override
    public boolean storesArrayValuesInOrder() {
        return fieldType().storesArrayOrderInline();
    }
}
