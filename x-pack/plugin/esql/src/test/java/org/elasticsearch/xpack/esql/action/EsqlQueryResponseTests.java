/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.TestCircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ExponentialHistogramBlockBuilder;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.TDigestBlockBuilder;
import org.elasticsearch.compute.data.TDigestHolder;
import org.elasticsearch.compute.operator.AbstractPageMappingOperator;
import org.elasticsearch.compute.operator.CapturingExternalSourceStatus;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.DriverSleeps;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.compute.operator.PlanProfile;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Predicates;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Types;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramCircuitBreaker;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent;
import org.elasticsearch.geo.GeometryTestUtils;
import org.elasticsearch.geo.ShapeTestUtils;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.geometry.utils.Geohash;
import org.elasticsearch.h3.H3;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.rest.action.RestActions;
import org.elasticsearch.search.aggregations.bucket.geogrid.GeoTileUtils;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.test.AbstractChunkedSerializingTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xcontent.InstantiatingObjectParser;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ParserConstructor;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.analytics.mapper.EncodedTDigest;
import org.elasticsearch.xpack.core.analytics.mapper.TDigestParser;
import org.elasticsearch.xpack.esql.CsvTestUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainer;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainerCodec;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.DateUtils;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.versionfield.Version;
import org.junit.After;
import org.junit.Before;

import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;

import static org.elasticsearch.common.xcontent.ChunkedToXContent.wrapAsToXContent;
import static org.elasticsearch.common.xcontent.XContentParserUtils.ensureExpectedToken;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;
import static org.elasticsearch.xpack.esql.action.EsqlExecutionInfoTests.createEsqlExecutionInfo;
import static org.elasticsearch.xpack.esql.action.EsqlQueryResponse.DROP_NULL_COLUMNS_OPTION;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.CARTESIAN;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.GEO;
import static org.elasticsearch.xpack.esql.type.EsFieldTestUtils.randomOriginalTypes;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.dateNanosToLong;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.dateTimeToLong;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.longToUnsignedLong;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.parseDateRange;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.parseDoubleRange;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.stringToGeo;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.stringToIP;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.stringToSpatial;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.stringToVersion;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class EsqlQueryResponseTests extends AbstractChunkedSerializingTestCase<EsqlQueryResponse> {
    private BlockFactory blockFactory;

    @Before
    public void newBlockFactory() {
        blockFactory = BlockFactory.builder(
            new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking()
        ).build();
    }

    @After
    public void blockFactoryEmpty() {
        assertThat(blockFactory.breaker().getUsed(), equalTo(0L));
    }

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        return new NamedWriteableRegistry(List.of(AbstractPageMappingOperator.Status.ENTRY, ExternalStatus.ENTRY));
    }

    @Override
    protected EsqlQueryResponse createXContextTestInstance(XContentType xContentType) {
        // columnar param can't be different from the default value (false) since the EsqlQueryResponse will be serialized (by some random
        // XContentType, not to a StreamOutput) and parsed back, which doesn't preserve columnar field's value.
        return randomResponse(false, null);
    }

    @Override
    protected EsqlQueryResponse createTestInstance() {
        return randomResponse(randomBoolean(), randomProfile());
    }

    EsqlQueryResponse randomResponse(boolean columnar, EsqlQueryResponse.Profile profile) {
        return randomResponseAsync(columnar, profile, false);
    }

    EsqlQueryResponse randomResponseAsync(boolean columnar, EsqlQueryResponse.Profile profile, boolean async) {
        int noCols = randomIntBetween(1, 10);
        List<ColumnInfoImpl> columns = randomList(noCols, noCols, this::randomColumnInfo);
        int noPages = randomIntBetween(1, 20);
        List<Page> values = randomList(noPages, noPages, () -> randomPage(columns));
        String id = null;
        boolean isRunning = false;
        long startTimeMillis = 0L;
        long expirationTimeMillis = 0L;
        if (async) {
            id = randomAlphaOfLengthBetween(1, 16);
            isRunning = randomBoolean();
        }
        return new EsqlQueryResponse(
            columns,
            values,
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            profile,
            columnar,
            id,
            isRunning,
            async,
            ZoneOffset.UTC,
            startTimeMillis,
            expirationTimeMillis,
            createExecutionInfo()
        );
    }

    EsqlExecutionInfo createExecutionInfo() {
        EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
        TimeSpanMarkerTestUtil.setTimespan(executionInfo.queryProfile().total(), 5000);
        executionInfo.swapCluster(
            "",
            (k, v) -> new EsqlExecutionInfo.Cluster(
                "",
                "",
                "logs-1",
                EsqlExecutionInfo.Cluster.Status.SUCCESSFUL,
                10,
                10,
                3,
                0,
                null,
                new TimeValue(4444L)
            )
        );
        executionInfo.swapCluster(
            "remote1",
            (k, v) -> new EsqlExecutionInfo.Cluster(
                "remote1",
                "remote1",
                "remote1:logs-1",
                EsqlExecutionInfo.Cluster.Status.SUCCESSFUL,
                12,
                12,
                5,
                0,
                null,
                new TimeValue(4999L)
            )
        );
        return executionInfo;
    }

    private ColumnInfoImpl randomColumnInfo() {
        DataType type = randomValueOtherThanMany(
            t -> false == DataType.isPrimitiveAndSupported(t)
                || t == DataType.DATE_PERIOD
                || t == DataType.TIME_DURATION
                || t == DataType.AGGREGATE_METRIC_DOUBLE
                || t == DataType.TSID_DATA_TYPE
                || t == DataType.TIME_SERIES_METADATA_DATA_TYPE
                || t == DataType.NESTED
                || t == DataType.DATE_RANGE
                || t == DataType.PARTIAL_AGG,
            () -> randomFrom(DataType.types())
        ).widenSmallNumeric();
        return new ColumnInfoImpl(randomAlphaOfLength(10), type.esType(), randomOriginalTypes());
    }

    @Nullable
    public static List<String> randomOriginalTypes() {
        return randomBoolean() ? null : randomOriginalTypes();
    }

    private EsqlQueryResponse.Profile randomProfile() {
        if (randomBoolean()) {
            return null;
        }
        return new EsqlQueryResponseProfileTests().createTestInstance();
    }

    private Page randomPage(List<ColumnInfoImpl> columns) {
        return new Page(columns.stream().map(c -> {
            Block.Builder builder = PlannerUtils.toElementType(c.type()).newBlockBuilder(1, blockFactory);
            switch (c.type()) {
                case UNSIGNED_LONG, LONG, COUNTER_LONG -> ((LongBlock.Builder) builder).appendLong(randomLong());
                case INTEGER, COUNTER_INTEGER -> ((IntBlock.Builder) builder).appendInt(randomInt());
                case DOUBLE, COUNTER_DOUBLE -> ((DoubleBlock.Builder) builder).appendDouble(randomDouble());
                case KEYWORD -> ((BytesRefBlock.Builder) builder).appendBytesRef(new BytesRef(randomAlphaOfLength(10)));
                case TEXT -> ((BytesRefBlock.Builder) builder).appendBytesRef(new BytesRef(randomAlphaOfLength(10000)));
                case IP -> ((BytesRefBlock.Builder) builder).appendBytesRef(
                    new BytesRef(InetAddressPoint.encode(randomIp(randomBoolean())))
                );
                case DATETIME -> ((LongBlock.Builder) builder).appendLong(randomInstant().toEpochMilli());
                case BOOLEAN -> ((BooleanBlock.Builder) builder).appendBoolean(randomBoolean());
                case UNSUPPORTED -> ((BytesRefBlock.Builder) builder).appendNull();
                // TODO - add a random instant thing here?
                case DATE_NANOS -> ((LongBlock.Builder) builder).appendLong(randomNonNegativeLong());
                case VERSION -> ((BytesRefBlock.Builder) builder).appendBytesRef(new Version(randomIdentifier()).toBytesRef());
                case GEO_POINT -> ((BytesRefBlock.Builder) builder).appendBytesRef(GEO.asWkb(GeometryTestUtils.randomPoint()));
                case CARTESIAN_POINT -> ((BytesRefBlock.Builder) builder).appendBytesRef(CARTESIAN.asWkb(ShapeTestUtils.randomPoint()));
                case GEO_SHAPE -> ((BytesRefBlock.Builder) builder).appendBytesRef(
                    GEO.asWkb(GeometryTestUtils.randomGeometry(randomBoolean()))
                );
                case CARTESIAN_SHAPE -> ((BytesRefBlock.Builder) builder).appendBytesRef(
                    CARTESIAN.asWkb(ShapeTestUtils.randomGeometry(randomBoolean()))
                );
                case GEOHASH -> {
                    Point p = GeometryTestUtils.randomPoint();
                    ((LongBlock.Builder) builder).appendLong(
                        Geohash.longEncode(p.getX(), p.getY(), randomIntBetween(1, Geohash.PRECISION))
                    );
                }
                case GEOTILE -> {
                    Point p = GeometryTestUtils.randomPoint();
                    ((LongBlock.Builder) builder).appendLong(
                        GeoTileUtils.longEncode(p.getX(), p.getY(), randomIntBetween(0, GeoTileUtils.MAX_ZOOM))
                    );
                }
                case GEOHEX -> {
                    Point p = GeometryTestUtils.randomPoint();
                    ((LongBlock.Builder) builder).appendLong(H3.geoToH3(p.getLat(), p.getLon(), randomIntBetween(1, H3.MAX_H3_RES)));
                }
                case AGGREGATE_METRIC_DOUBLE -> {
                    BlockLoader.AggregateMetricDoubleBuilder aggBuilder = (BlockLoader.AggregateMetricDoubleBuilder) builder;
                    aggBuilder.min().appendDouble(randomDouble());
                    aggBuilder.max().appendDouble(randomDouble());
                    aggBuilder.sum().appendDouble(randomDouble());
                    aggBuilder.count().appendInt(randomInt());
                }
                case NULL -> builder.appendNull();
                case SOURCE -> {
                    try {
                        ((BytesRefBlock.Builder) builder).appendBytesRef(
                            BytesReference.bytes(
                                JsonXContent.contentBuilder()
                                    .startObject()
                                    .field(randomAlphaOfLength(3), randomAlphaOfLength(10))
                                    .endObject()
                            ).toBytesRef()
                        );
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
                case FLATTENED -> {
                    try {
                        ((BytesRefBlock.Builder) builder).appendBytesRef(
                            BytesReference.bytes(
                                JsonXContent.contentBuilder()
                                    .startObject()
                                    .field(randomAlphaOfLength(3), randomAlphaOfLength(10))
                                    .endObject()
                            ).toBytesRef()
                        );
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
                case DENSE_VECTOR -> {
                    BlockLoader.FloatBuilder floatBuilder = (BlockLoader.FloatBuilder) builder;
                    int dims = randomIntBetween(32, 64) * 2; // min 64 dims, always even
                    floatBuilder.beginPositionEntry();
                    for (int i = 0; i < dims; i++) {
                        floatBuilder.appendFloat(randomFloat());
                    }
                    floatBuilder.endPositionEntry();
                }
                case TSID_DATA_TYPE -> {
                    BytesRef tsIdValue = (BytesRef) EsqlTestUtils.randomLiteral(DataType.TSID_DATA_TYPE).value();
                    ((BytesRefBlock.Builder) builder).appendBytesRef(tsIdValue);
                }
                case EXPONENTIAL_HISTOGRAM -> {
                    ExponentialHistogramBlockBuilder expBuilder = (ExponentialHistogramBlockBuilder) builder;
                    int valueCount = randomIntBetween(0, 500);
                    int bucketCount = randomIntBetween(4, Math.max(4, valueCount));
                    ExponentialHistogram histo = ExponentialHistogram.create(
                        bucketCount,
                        ExponentialHistogramCircuitBreaker.noop(),
                        randomDoubles(valueCount).toArray()
                    );
                    expBuilder.append(histo);
                }
                case DOUBLE_RANGE -> {
                    double first = randomDouble();
                    double second;
                    do {
                        second = randomDouble();
                    } while (first == second);
                    BlockLoader.DoubleRangeBuilder rangeBuilder = (BlockLoader.DoubleRangeBuilder) builder;
                    rangeBuilder.from().appendDouble(Math.min(first, second));
                    rangeBuilder.to().appendDouble(Math.max(first, second));
                }
                case TDIGEST -> ((TDigestBlockBuilder) builder).appendTDigest(EsqlTestUtils.randomTDigest());
                case HISTOGRAM -> ((BytesRefBlock.Builder) builder).appendBytesRef(EsqlTestUtils.randomHistogram());
                default -> throw new UnsupportedOperationException("unsupported data type [" + c + "]");
            }
            return builder.build();
        }).toArray(Block[]::new));
    }

    @Override
    protected EsqlQueryResponse mutateInstance(EsqlQueryResponse instance) {
        boolean allNull = true;
        for (ColumnInfoImpl info : instance.columns()) {
            // values inside NULL and UNSUPPORTED blocks cannot be mutated, because they are all null
            if (info.type() != DataType.NULL && info.type() != DataType.UNSUPPORTED) {
                allNull = false;
            }
        }
        List<ColumnInfoImpl> columns = instance.columns();
        List<Page> pages = deepCopyOfPages(instance);
        long documentsFound = instance.documentsFound();
        long valuesLoaded = instance.valuesLoaded();
        EsqlQueryResponse.Profile profile = instance.profile();
        boolean columnar = instance.columnar();
        boolean isAsync = instance.isAsync();
        ZoneId zoneId = instance.zoneId();
        EsqlExecutionInfo executionInfo = instance.getExecutionInfo();
        switch (allNull ? between(0, 4) : between(0, 5)) {
            case 0 -> {
                int mutCol = between(0, instance.columns().size() - 1);
                columns = new ArrayList<>(instance.columns());
                // keep the type the same so the values are still valid but change the name
                ColumnInfoImpl mut = columns.get(mutCol);
                columns.set(mutCol, new ColumnInfoImpl(mut.name() + "mut", mut.type(), mut.originalTypes()));
            }
            case 1 -> documentsFound = randomValueOtherThan(documentsFound, ESTestCase::randomNonNegativeLong);
            case 2 -> valuesLoaded = randomValueOtherThan(valuesLoaded, ESTestCase::randomNonNegativeLong);
            case 3 -> columnar = false == columnar;
            case 4 -> profile = randomValueOtherThan(profile, this::randomProfile);
            case 5 -> {
                assert allNull == false
                    : "can't replace values while preserving types if all pages are null - the only valid values are null";
                int noPages = instance.pages().size();
                List<Page> differentPages = List.of();
                do {
                    differentPages.forEach(p -> Releasables.closeExpectNoException(p::releaseBlocks));
                    differentPages = randomList(noPages, noPages, () -> randomPage(instance.columns()));
                } while (differentPages.equals(instance.pages()));
                pages.forEach(Page::releaseBlocks);
                pages = differentPages;
            }
            default -> throw new IllegalArgumentException();
        }
        return new EsqlQueryResponse(
            columns,
            pages,
            documentsFound,
            valuesLoaded,
            profile,
            columnar,
            isAsync,
            zoneId,
            0L,
            0L,
            executionInfo
        );
    }

    private List<Page> deepCopyOfPages(EsqlQueryResponse response) {
        List<Page> deepCopiedPages = new ArrayList<>(response.pages().size());
        for (Page p : response.pages()) {
            Block[] deepCopiedBlocks = new Block[p.getBlockCount()];
            for (int b = 0; b < p.getBlockCount(); b++) {
                deepCopiedBlocks[b] = BlockUtils.deepCopyOf(p.getBlock(b), blockFactory);
            }
            deepCopiedPages.add(new Page(deepCopiedBlocks));
        }
        assertThat(deepCopiedPages, equalTo(response.pages()));
        return deepCopiedPages;
    }

    @Override
    protected Writeable.Reader<EsqlQueryResponse> instanceReader() {
        return EsqlQueryResponse.reader(blockFactory);
    }

    @Override
    protected EsqlQueryResponse doParseInstance(XContentParser parser) {
        return ResponseBuilder.fromXContent(parser);
    }

    /**
     * Used to test round tripping through x-content. Unlike lots of other
     * response objects, ESQL doesn't have production code that can parse
     * the response because it doesn't need it. But we want to test random
     * responses are valid. This helps with that by parsing it into a
     * response.
     */
    public static class ResponseBuilder {
        private static final ParseField ID = new ParseField("id");
        private static final ParseField IS_RUNNING = new ParseField("is_running");
        private static final InstantiatingObjectParser<ResponseBuilder, Void> PARSER;

        static {
            InstantiatingObjectParser.Builder<ResponseBuilder, Void> parser = InstantiatingObjectParser.builder(
                "esql/query_response",
                true,
                ResponseBuilder.class
            );
            parser.declareString(optionalConstructorArg(), ID);
            parser.declareField(
                optionalConstructorArg(),
                p -> p.currentToken() == XContentParser.Token.VALUE_NULL ? false : p.booleanValue(),
                IS_RUNNING,
                ObjectParser.ValueType.BOOLEAN_OR_NULL
            );
            parser.declareInt(constructorArg(), new ParseField("took"));
            parser.declareLong(constructorArg(), new ParseField("documents_found"));
            parser.declareLong(constructorArg(), new ParseField("values_loaded"));
            parser.declareObjectArray(constructorArg(), (p, c) -> ColumnInfoImpl.fromXContent(p), new ParseField("columns"));
            parser.declareField(constructorArg(), (p, c) -> p.list(), new ParseField("values"), ObjectParser.ValueType.OBJECT_ARRAY);
            parser.declareObject(optionalConstructorArg(), (p, c) -> parseClusters(p), new ParseField("_clusters"));
            PARSER = parser.build();
        }

        // Used for XContent reconstruction
        private final EsqlQueryResponse response;

        @ParserConstructor
        public ResponseBuilder(
            @Nullable String asyncExecutionId,
            Boolean isRunning,
            Integer took,
            long documentsFound,
            long valuesLoaded,
            List<ColumnInfoImpl> columns,
            List<List<Object>> values,
            EsqlExecutionInfo executionInfo
        ) {
            TimeSpanMarkerTestUtil.setTimespan(executionInfo.queryProfile().total(), took);
            this.response = new EsqlQueryResponse(
                columns,
                List.of(valuesToPage(TestBlockFactory.getNonBreakingInstance(), columns, values)),
                documentsFound,
                valuesLoaded,
                null,
                false,
                asyncExecutionId,
                isRunning != null,
                isAsync(asyncExecutionId, isRunning),
                ZoneOffset.UTC,
                0L,
                0L,
                executionInfo
            );
        }

        static EsqlExecutionInfo parseClusters(XContentParser parser) throws IOException {
            XContentParser.Token token = parser.currentToken();
            ensureExpectedToken(XContentParser.Token.START_OBJECT, token, parser);
            int total = -1;
            int successful = -1;
            int skipped = -1;
            int running = 0;
            int partial = 0;
            int failed = 0;
            ConcurrentMap<String, EsqlExecutionInfo.Cluster> clusterInfoMap = ConcurrentCollections.newConcurrentMap();
            String currentFieldName = null;
            while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                if (token == XContentParser.Token.FIELD_NAME) {
                    currentFieldName = parser.currentName();
                } else if (token.isValue()) {
                    if (EsqlExecutionInfo.TOTAL_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                        total = parser.intValue();
                    } else if (EsqlExecutionInfo.SUCCESSFUL_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                        successful = parser.intValue();
                    } else if (EsqlExecutionInfo.SKIPPED_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                        skipped = parser.intValue();
                    } else if (EsqlExecutionInfo.RUNNING_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                        running = parser.intValue();
                    } else if (EsqlExecutionInfo.PARTIAL_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                        partial = parser.intValue();
                    } else if (EsqlExecutionInfo.FAILED_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                        failed = parser.intValue();
                    } else {
                        parser.skipChildren();
                    }
                } else if (token == XContentParser.Token.START_OBJECT) {
                    if (EsqlExecutionInfo.DETAILS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                        String currentDetailsFieldName = null;
                        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                            if (token == XContentParser.Token.FIELD_NAME) {
                                currentDetailsFieldName = parser.currentName();  // cluster alias
                                if (currentDetailsFieldName.equals(EsqlExecutionInfo.LOCAL_CLUSTER_NAME_REPRESENTATION)) {
                                    currentDetailsFieldName = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
                                }
                            } else if (token == XContentParser.Token.START_OBJECT) {
                                EsqlExecutionInfo.Cluster c = parseCluster(currentDetailsFieldName, parser);
                                clusterInfoMap.put(currentDetailsFieldName, c);
                            } else {
                                parser.skipChildren();
                            }
                        }
                    } else {
                        parser.skipChildren();
                    }
                } else {
                    parser.skipChildren();
                }
            }
            if (clusterInfoMap.isEmpty()) {
                return createEsqlExecutionInfo(true);
            } else {
                return new EsqlExecutionInfo(clusterInfoMap, Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.CCS_ONLY);
            }
        }

        private static EsqlExecutionInfo.Cluster parseCluster(String clusterAlias, XContentParser parser) throws IOException {
            XContentParser.Token token = parser.currentToken();
            ensureExpectedToken(XContentParser.Token.START_OBJECT, token, parser);

            String indexExpression = null;
            String status = "running";
            long took = -1L;
            // these are all from the _shards section
            int totalShards = -1;
            int successfulShards = -1;
            int skippedShards = -1;
            int failedShards = -1;

            String currentFieldName = null;
            while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                if (token == XContentParser.Token.FIELD_NAME) {
                    currentFieldName = parser.currentName();
                } else if (token.isValue()) {
                    if (EsqlExecutionInfo.Cluster.INDICES_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                        indexExpression = parser.text();
                    } else if (EsqlExecutionInfo.Cluster.STATUS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                        status = parser.text();
                    } else if (EsqlExecutionInfo.TOOK.match(currentFieldName, parser.getDeprecationHandler())) {
                        took = parser.longValue();
                    } else {
                        parser.skipChildren();
                    }
                } else if (RestActions._SHARDS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                        if (token == XContentParser.Token.FIELD_NAME) {
                            currentFieldName = parser.currentName();
                        } else if (token.isValue()) {
                            if (RestActions.FAILED_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                                failedShards = parser.intValue();
                            } else if (RestActions.SUCCESSFUL_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                                successfulShards = parser.intValue();
                            } else if (RestActions.TOTAL_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                                totalShards = parser.intValue();
                            } else if (RestActions.SKIPPED_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                                skippedShards = parser.intValue();
                            } else {
                                parser.skipChildren();
                            }
                        } else {
                            parser.skipChildren();
                        }
                    }
                } else {
                    parser.skipChildren();
                }
            }

            Integer totalShardsFinal = totalShards == -1 ? null : totalShards;
            Integer successfulShardsFinal = successfulShards == -1 ? null : successfulShards;
            Integer skippedShardsFinal = skippedShards == -1 ? null : skippedShards;
            Integer failedShardsFinal = failedShards == -1 ? null : failedShards;
            TimeValue tookTimeValue = took == -1L ? null : new TimeValue(took);
            return new EsqlExecutionInfo.Cluster(
                clusterAlias,
                clusterAlias,
                indexExpression,
                EsqlExecutionInfo.Cluster.Status.valueOf(status.toUpperCase(Locale.ROOT)),
                totalShardsFinal,
                successfulShardsFinal,
                skippedShardsFinal,
                failedShardsFinal,
                null,
                tookTimeValue
            );
        }

        static boolean isAsync(@Nullable String asyncExecutionId, Boolean isRunning) {
            if (asyncExecutionId != null || isRunning != null) {
                return true;
            }
            return false;
        }

        static EsqlQueryResponse fromXContent(XContentParser parser) {
            return PARSER.apply(parser, null).response;
        }
    }

    public static int clusterDetailsSize(int numClusters) {
        /* Example:
        "_clusters" : {
            "total" : 2,
            "successful" : 2,
            "running" : 0,
            "skipped" : 0,
            "partial" : 0,
            "failed" : 0,
            "details" : {
                "(local)" : {
                    "status" : "successful",
                    "indices" : "logs-1",
                    "took" : 4444,
                    "_shards" : {
                      "total" : 10,
                      "successful" : 10,
                      "skipped" : 3,
                      "failed" : 0
                    }
                },
                "remote1" : {
                    "status" : "successful",
                    "indices" : "remote1:logs-1",
                    "took" : 4999,
                    "_shards" : {
                      "total" : 12,
                      "successful" : 12,
                      "skipped" : 5,
                      "failed" : 0
                    }
                }
            }
         }
         */
        return numClusters * 4 + 1;
    }

    public void testDeserializeReleasesAlreadyReadPagesOnFailure() throws IOException {
        int pageCount = between(10, 20);
        List<ColumnInfoImpl> columns = randomList(1, 10, this::nonNullRandomColumnInfo);
        List<Page> pages = randomList(pageCount, pageCount, () -> randomPage(columns));
        BytesReference wireBytes;
        EsqlExecutionInfo info = createExecutionInfo();
        try (
            var response = new EsqlQueryResponse(columns, pages, 0L, 0L, null, false, null, false, false, ZoneOffset.UTC, 0, 0, info);
            var out = new BytesStreamOutput()
        ) {
            out.setTransportVersion(TransportVersion.current());
            response.writeTo(out);
            wireBytes = out.bytes();
        }

        long pagesHeapBytes = pages.stream().mapToLong(Page::ramBytesUsedByBlocks).sum();
        BlockFactory receiverFactory = newReceiverBlockFactory(ByteSizeValue.ofBytes(pagesHeapBytes / 2));
        try (BlockStreamInput in = receiverStream(wireBytes, receiverFactory)) {
            expectThrows(CircuitBreakingException.class, () -> EsqlQueryResponse.deserialize(in));
        }

        assertThat("All memory should be released", receiverFactory.breaker().getUsed(), equalTo(0L));
    }

    private ColumnInfoImpl nonNullRandomColumnInfo() {
        return randomValueOtherThanMany(c -> c.type() == DataType.UNSUPPORTED || c.type() == DataType.NULL, this::randomColumnInfo);
    }

    public void testDeserializeReleasesPagesOnTrailingReadFailure() throws IOException {
        BytesReference wireBytes;
        try (EsqlQueryResponse response = randomResponse(false, null); BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(TransportVersion.current());
            response.writeTo(out);
            wireBytes = out.bytes();
        }

        BytesReference truncated = wireBytes.slice(0, wireBytes.length() - 1);
        BlockFactory receiverFactory = newReceiverBlockFactory(ByteSizeValue.ofMb(4));
        try (BlockStreamInput in = receiverStream(truncated, receiverFactory)) {
            expectThrows(EOFException.class, () -> EsqlQueryResponse.deserialize(in));
        }
        assertThat("All memory should be released", receiverFactory.breaker().getUsed(), equalTo(0L));
    }

    private BlockFactory newReceiverBlockFactory(ByteSizeValue limit) {
        return BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, limit).withCircuitBreaking()).build();
    }

    private BlockStreamInput receiverStream(BytesReference bytes, BlockFactory factory) throws IOException {
        StreamInput delegate = new NamedWriteableAwareStreamInput(bytes.streamInput(), getNamedWriteableRegistry());
        BlockStreamInput in = new BlockStreamInput(delegate, factory);
        in.setTransportVersion(TransportVersion.current());
        return in;
    }

    public void testChunkResponseSizeColumnar() {
        try (EsqlQueryResponse resp = randomResponse(true, null)) {
            int columnCount = resp.pages().get(0).getBlockCount();
            int bodySize = resp.pages().stream().mapToInt(p -> p.getPositionCount() * p.getBlockCount()).sum() + columnCount * 2;
            assertChunkCount(resp, r -> 6 + clusterDetailsSize(resp.getExecutionInfo().clusterInfo.size()) + bodySize);
        }

        try (EsqlQueryResponse resp = randomResponseAsync(true, null, true)) {
            int columnCount = resp.pages().get(0).getBlockCount();
            int bodySize = resp.pages().stream().mapToInt(p -> p.getPositionCount() * p.getBlockCount()).sum() + columnCount * 2;
            assertChunkCount(resp, r -> 7 + clusterDetailsSize(resp.getExecutionInfo().clusterInfo.size()) + bodySize); // is_running
        }
    }

    public void testChunkResponseSizeRows() {
        try (EsqlQueryResponse resp = randomResponse(false, null)) {
            int bodySize = resp.pages().stream().mapToInt(Page::getPositionCount).sum();
            assertChunkCount(resp, r -> 6 + clusterDetailsSize(resp.getExecutionInfo().clusterInfo.size()) + bodySize);
        }
        try (EsqlQueryResponse resp = randomResponseAsync(false, null, true)) {
            int bodySize = resp.pages().stream().mapToInt(Page::getPositionCount).sum();
            assertChunkCount(resp, r -> 7 + clusterDetailsSize(resp.getExecutionInfo().clusterInfo.size()) + bodySize);
        }
    }

    /**
     * {@code driver_nanos}, the search load and the peak memory round-trip on current nodes. Nodes that predate them read 0,
     * while {@code cpu_nanos} still round-trips.
     */
    public void testDriverNanosSerialization() throws IOException {
        try (
            EsqlQueryResponse response = new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("foo", "integer", null)),
                List.of(new Page(blockFactory.newIntArrayVector(new int[] { 40, 80 }, 2).asBlock())),
                3,
                100,
                2222,
                4444,
                6666,
                7777,
                8888,
                9999,
                new SearchLoadMetrics(11, 12, 13),
                1414,
                null,
                true,
                null,
                false,
                false,
                ZoneOffset.UTC,
                0,
                0,
                null,
                null
            )
        ) {
            try (EsqlQueryResponse copy = copyInstance(response, TransportVersion.current())) {
                assertThat(copy.cpuNanos(), equalTo(8888L));
                assertThat(copy.driverNanos(), equalTo(9999L));
                assertThat(copy.searchLoad(), equalTo(new SearchLoadMetrics(11, 12, 13)));
                assertThat(copy.peakMemoryBytes(), equalTo(1414L));
            }
            TransportVersion beforePeakMemory = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("search_peak_memory"));
            try (EsqlQueryResponse copy = copyInstance(response, beforePeakMemory)) {
                assertThat(copy.searchLoad(), equalTo(new SearchLoadMetrics(11, 12, 13)));
                assertThat(copy.peakMemoryBytes(), equalTo(0L));
            }
            TransportVersion beforeSearchLoad = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("search_load_report"));
            try (EsqlQueryResponse copy = copyInstance(response, beforeSearchLoad)) {
                assertThat(copy.driverNanos(), equalTo(9999L));
                assertThat(copy.searchLoad(), equalTo(SearchLoadMetrics.EMPTY));
            }
            TransportVersion beforeDriverNanos = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_driver_nanos"));
            try (EsqlQueryResponse copy = copyInstance(response, beforeDriverNanos)) {
                assertThat(copy.cpuNanos(), equalTo(8888L));
                assertThat(copy.driverNanos(), equalTo(0L));
            }
        }
    }

    public void testBytesScannedRecoveredWhenAsyncResponseUsesOldVersion() throws IOException {
        DriverProfile driver = new DriverProfile(
            "test",
            "cluster",
            "node",
            0,
            0,
            0,
            0,
            0,
            0,
            List.of(new OperatorStatus("external", new ExternalStatus(30))),
            DriverSleeps.empty()
        );
        EsqlExecutionInfo executionInfo = createExecutionInfo();
        executionInfo.queryProfile().bytesScanned(60);
        try (
            EsqlQueryResponse response = new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("foo", "integer", null)),
                List.of(new Page(blockFactory.newIntArrayVector(new int[] { 40 }, 1).asBlock())),
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                SearchLoadMetrics.EMPTY,
                0,
                new EsqlQueryResponse.Profile(List.of(driver, driver), List.of(), null),
                false,
                "async-id",
                false,
                true,
                ZoneOffset.UTC,
                0,
                0,
                executionInfo,
                null
            )
        ) {
            TransportVersion before = TransportVersionUtils.getPreviousVersion(DriverCompletionInfo.ESQL_EXTERNAL_BYTES_SCANNED);
            try (EsqlQueryResponse copy = copyInstance(response, before)) {
                assertThat(copy.getExecutionInfo().queryProfile().bytesScanned(), equalTo(60L));
            }
        }
    }

    /**
     * Positive coverage of the query-wide rollup fields at the response root. The existing
     * XContent tests all assert zero — this one asserts the values appear in the JSON exactly
     * as supplied to the constructor, guarding against a regression that silently zeros them out.
     */
    public void testRollupFieldsPropagatedToXContent() {
        try (
            EsqlQueryResponse response = new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("foo", "integer", null)),
                List.of(new Page(blockFactory.newIntArrayVector(new int[] { 40, 80 }, 2).asBlock())),
                3,    // documents_found
                100,  // values_loaded
                2222, // rows_emitted
                4444, // bytes_read
                6666, // read_nanos
                7777, // read_cpu_nanos
                8888, // cpu_nanos
                9999, // driver_nanos
                new SearchLoadMetrics(1212, 1313, 1414), // search_load
                1515, // search_peak_memory_bytes
                null,
                true,
                null,
                false,
                false,
                ZoneOffset.UTC,
                0,
                0,
                null,
                null
            )
        ) {
            assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo("""
                {
                  "documents_found" : 3,
                  "values_loaded" : 100,
                  "rows_emitted" : 2222,
                  "bytes_read" : 4444,
                  "read_nanos" : 6666,
                  "read_cpu_nanos" : 7777,
                  "cpu_nanos" : 8888,
                  "driver_nanos" : 9999,
                  "search_load_nanos" : 1212,
                  "search_cpu_nanos" : 1313,
                  "search_waiting_nanos" : 1414,
                  "search_peak_memory_bytes" : 1515,
                  "columns" : [
                    {
                      "name" : "foo",
                      "type" : "integer"
                    }
                  ],
                  "values" : [
                    [
                      40,
                      80
                    ]
                  ]
                }"""));
        }
    }

    public void testSimpleXContentColumnar() {
        try (EsqlQueryResponse response = simple(true)) {
            assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo("""
                {
                  "documents_found" : 3,
                  "values_loaded" : 100,
                  "rows_emitted" : 0,
                  "bytes_read" : 0,
                  "read_nanos" : 0,
                  "read_cpu_nanos" : 0,
                  "cpu_nanos" : 0,
                  "driver_nanos" : 0,
                  "search_load_nanos" : 0,
                  "search_cpu_nanos" : 0,
                  "search_waiting_nanos" : 0,
                  "search_peak_memory_bytes" : 0,
                  "columns" : [
                    {
                      "name" : "foo",
                      "type" : "integer"
                    }
                  ],
                  "values" : [
                    [
                      40,
                      80
                    ]
                  ]
                }"""));
        }
    }

    public void testSimpleXContentColumnarDropNulls() {
        try (EsqlQueryResponse response = simple(true)) {
            assertThat(
                Strings.toString(
                    wrapAsToXContent(response),
                    new ToXContent.MapParams(Map.of(DROP_NULL_COLUMNS_OPTION, "true")),
                    true,
                    false
                ),
                equalTo("""
                    {
                      "documents_found" : 3,
                      "values_loaded" : 100,
                      "rows_emitted" : 0,
                      "bytes_read" : 0,
                      "read_nanos" : 0,
                      "read_cpu_nanos" : 0,
                      "cpu_nanos" : 0,
                      "driver_nanos" : 0,
                      "search_load_nanos" : 0,
                      "search_cpu_nanos" : 0,
                      "search_waiting_nanos" : 0,
                      "search_peak_memory_bytes" : 0,
                      "all_columns" : [
                        {
                          "name" : "foo",
                          "type" : "integer"
                        }
                      ],
                      "columns" : [
                        {
                          "name" : "foo",
                          "type" : "integer"
                        }
                      ],
                      "values" : [
                        [
                          40,
                          80
                        ]
                      ]
                    }""")
            );
        }
    }

    public void testSimpleXContentColumnarAsync() {
        try (EsqlQueryResponse response = simple(true, true)) {
            assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo("""
                {
                  "is_running" : false,
                  "documents_found" : 3,
                  "values_loaded" : 100,
                  "rows_emitted" : 0,
                  "bytes_read" : 0,
                  "read_nanos" : 0,
                  "read_cpu_nanos" : 0,
                  "cpu_nanos" : 0,
                  "driver_nanos" : 0,
                  "search_load_nanos" : 0,
                  "search_cpu_nanos" : 0,
                  "search_waiting_nanos" : 0,
                  "search_peak_memory_bytes" : 0,
                  "columns" : [
                    {
                      "name" : "foo",
                      "type" : "integer"
                    }
                  ],
                  "values" : [
                    [
                      40,
                      80
                    ]
                  ]
                }"""));
        }
    }

    public void testApproximationAppliedXContent() {
        assertThat(renderApproximationApplied(Boolean.TRUE), containsString("\"approximation_applied\":true"));
        assertThat(renderApproximationApplied(Boolean.FALSE), containsString("\"approximation_applied\":false"));
        assertThat(renderApproximationApplied(null), not(containsString("approximation_applied")));
    }

    private String renderApproximationApplied(Boolean approximationApplied) {
        try (
            EsqlQueryResponse response = new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("foo", "integer", null)),
                List.of(new Page(blockFactory.newIntArrayVector(new int[] { 40, 80 }, 2).asBlock())),
                3,
                100,
                0,
                0,
                0,
                0,
                0,
                0,
                SearchLoadMetrics.EMPTY,
                0L,
                null,
                true,
                null,
                false,
                false,
                ZoneOffset.UTC,
                0,
                0,
                null,
                approximationApplied
            )
        ) {
            return Strings.toString(wrapAsToXContent(response));
        }
    }

    public void testSimpleXContentColumnarWithTimezone() {
        ZoneId zoneId = ZoneId.of("Europe/Madrid");
        ZonedDateTime estDate = ZonedDateTime.of(2022, 1, 1, 0, 0, 0, 0, zoneId);
        ZonedDateTime cestDate = ZonedDateTime.of(2022, 6, 1, 0, 0, 0, 0, zoneId);
        try (
            EsqlQueryResponse response = new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("foo", "date", null), new ColumnInfoImpl("bar", "date_nanos", null)),
                List.of(
                    new Page(
                        blockFactory.newLongArrayVector(new long[] { DateUtils.asMillis(estDate), DateUtils.asMillis(cestDate) }, 2)
                            .asBlock(),
                        blockFactory.newLongArrayVector(new long[] { DateUtils.asNanos(estDate), DateUtils.asNanos(cestDate) }, 2).asBlock()
                    )
                ),
                3,
                100,
                null,
                true,
                false,
                zoneId,
                0L,
                0L,
                null
            )
        ) {
            assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo("""
                {
                  "documents_found" : 3,
                  "values_loaded" : 100,
                  "rows_emitted" : 0,
                  "bytes_read" : 0,
                  "read_nanos" : 0,
                  "read_cpu_nanos" : 0,
                  "cpu_nanos" : 0,
                  "driver_nanos" : 0,
                  "search_load_nanos" : 0,
                  "search_cpu_nanos" : 0,
                  "search_waiting_nanos" : 0,
                  "search_peak_memory_bytes" : 0,
                  "columns" : [
                    {
                      "name" : "foo",
                      "type" : "date"
                    },
                    {
                      "name" : "bar",
                      "type" : "date_nanos"
                    }
                  ],
                  "values" : [
                    [
                      "2022-01-01T00:00:00.000+01:00",
                      "2022-06-01T00:00:00.000+02:00"
                    ],
                    [
                      "2022-01-01T00:00:00.000+01:00",
                      "2022-06-01T00:00:00.000+02:00"
                    ]
                  ]
                }"""));
        }
    }

    public void testSimpleXContentRows() {
        try (EsqlQueryResponse response = simple(false)) {
            assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo("""
                {
                  "documents_found" : 3,
                  "values_loaded" : 100,
                  "rows_emitted" : 0,
                  "bytes_read" : 0,
                  "read_nanos" : 0,
                  "read_cpu_nanos" : 0,
                  "cpu_nanos" : 0,
                  "driver_nanos" : 0,
                  "search_load_nanos" : 0,
                  "search_cpu_nanos" : 0,
                  "search_waiting_nanos" : 0,
                  "search_peak_memory_bytes" : 0,
                  "columns" : [
                    {
                      "name" : "foo",
                      "type" : "integer"
                    }
                  ],
                  "values" : [
                    [
                      40
                    ],
                    [
                      80
                    ]
                  ]
                }"""));
        }
    }

    public void testSimpleXContentRowsAsync() {
        try (EsqlQueryResponse response = simple(false, true)) {
            assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo("""
                {
                  "is_running" : false,
                  "documents_found" : 3,
                  "values_loaded" : 100,
                  "rows_emitted" : 0,
                  "bytes_read" : 0,
                  "read_nanos" : 0,
                  "read_cpu_nanos" : 0,
                  "cpu_nanos" : 0,
                  "driver_nanos" : 0,
                  "search_load_nanos" : 0,
                  "search_cpu_nanos" : 0,
                  "search_waiting_nanos" : 0,
                  "search_peak_memory_bytes" : 0,
                  "columns" : [
                    {
                      "name" : "foo",
                      "type" : "integer"
                    }
                  ],
                  "values" : [
                    [
                      40
                    ],
                    [
                      80
                    ]
                  ]
                }"""));
        }
    }

    public void testSimpleXContentRowsWithTimezone() {
        ZoneId zoneId = ZoneId.of("Europe/Madrid");
        ZonedDateTime estDate = ZonedDateTime.of(2022, 1, 1, 0, 0, 0, 0, zoneId);
        ZonedDateTime cestDate = ZonedDateTime.of(2022, 6, 1, 0, 0, 0, 0, zoneId);
        try (
            EsqlQueryResponse response = new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("foo", "date", null), new ColumnInfoImpl("bar", "date_nanos", null)),
                List.of(
                    new Page(
                        blockFactory.newLongArrayVector(new long[] { DateUtils.asMillis(estDate), DateUtils.asMillis(cestDate) }, 2)
                            .asBlock(),
                        blockFactory.newLongArrayVector(new long[] { DateUtils.asNanos(estDate), DateUtils.asNanos(cestDate) }, 2).asBlock()
                    )
                ),
                3,
                100,
                null,
                false,
                false,
                zoneId,
                0L,
                0L,
                null
            )
        ) {
            assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo("""
                {
                  "documents_found" : 3,
                  "values_loaded" : 100,
                  "rows_emitted" : 0,
                  "bytes_read" : 0,
                  "read_nanos" : 0,
                  "read_cpu_nanos" : 0,
                  "cpu_nanos" : 0,
                  "driver_nanos" : 0,
                  "search_load_nanos" : 0,
                  "search_cpu_nanos" : 0,
                  "search_waiting_nanos" : 0,
                  "search_peak_memory_bytes" : 0,
                  "columns" : [
                    {
                      "name" : "foo",
                      "type" : "date"
                    },
                    {
                      "name" : "bar",
                      "type" : "date_nanos"
                    }
                  ],
                  "values" : [
                    [
                      "2022-01-01T00:00:00.000+01:00",
                      "2022-01-01T00:00:00.000+01:00"
                    ],
                    [
                      "2022-06-01T00:00:00.000+02:00",
                      "2022-06-01T00:00:00.000+02:00"
                    ]
                  ]
                }"""));
        }
    }

    public void testBasicXContentIdAndRunning() {
        try (
            EsqlQueryResponse response = new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("foo", "integer", null)),
                List.of(new Page(blockFactory.newIntArrayVector(new int[] { 40, 80 }, 2).asBlock())),
                10,
                99,
                null,
                false,
                "id-123",
                true,
                true,
                randomZone(),
                0L,
                0L,
                null
            )
        ) {
            assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo("""
                {
                  "id" : "id-123",
                  "is_running" : true,
                  "documents_found" : 10,
                  "values_loaded" : 99,
                  "rows_emitted" : 0,
                  "bytes_read" : 0,
                  "read_nanos" : 0,
                  "read_cpu_nanos" : 0,
                  "cpu_nanos" : 0,
                  "driver_nanos" : 0,
                  "search_load_nanos" : 0,
                  "search_cpu_nanos" : 0,
                  "search_waiting_nanos" : 0,
                  "search_peak_memory_bytes" : 0,
                  "columns" : [
                    {
                      "name" : "foo",
                      "type" : "integer"
                    }
                  ],
                  "values" : [
                    [
                      40
                    ],
                    [
                      80
                    ]
                  ]
                }"""));
        }
    }

    public void testXContentOriginalTypes() {
        try (
            EsqlQueryResponse response = new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("foo", "unsupported", List.of("foo", "bar"))),
                List.of(new Page(blockFactory.newConstantNullBlock(2))),
                1,
                1,
                null,
                false,
                null,
                false,
                false,
                randomZone(),
                0L,
                0L,
                null
            )
        ) {
            assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo("""
                {
                  "documents_found" : 1,
                  "values_loaded" : 1,
                  "rows_emitted" : 0,
                  "bytes_read" : 0,
                  "read_nanos" : 0,
                  "read_cpu_nanos" : 0,
                  "cpu_nanos" : 0,
                  "driver_nanos" : 0,
                  "search_load_nanos" : 0,
                  "search_cpu_nanos" : 0,
                  "search_waiting_nanos" : 0,
                  "search_peak_memory_bytes" : 0,
                  "columns" : [
                    {
                      "name" : "foo",
                      "type" : "unsupported",
                      "original_types" : [
                        "foo",
                        "bar"
                      ]
                    }
                  ],
                  "values" : [
                    [
                      null
                    ],
                    [
                      null
                    ]
                  ]
                }"""));
        }
    }

    /**
     * {@code _source} values are copied into a JSON response byte for byte when that is safe, and re-serialised token by token
     * otherwise. Both paths have to produce the same, valid, document, including the separators between the rows and between
     * a row's columns, and a {@code _source} stored in another content type has to be converted rather than copied.
     */
    public void testSourceXContent() throws IOException {
        // Compact but otherwise unusual formatting that a token-by-token copy would normalise away, so the two paths are told apart.
        String firstSource = "{\"title\" : \"first\",\"nested\":{\"a\":[1,2,{\"b\":null}]}}";
        String secondSource = "{\"title\":\"second\"}";
        BytesReference cborSource;
        try (XContentBuilder cbor = XContentBuilder.builder(XContentType.CBOR.xContent())) {
            cbor.startObject().field("title", "third").endObject();
            cborSource = BytesReference.bytes(cbor);
        }
        try (
            BytesRefBlock.Builder sources = blockFactory.newBytesRefBlockBuilder(3);
            IntBlock.Builder ids = blockFactory.newIntBlockBuilder(3)
        ) {
            sources.appendBytesRef(new BytesRef(firstSource));
            sources.appendBytesRef(new BytesRef(secondSource));
            sources.appendBytesRef(cborSource.toBytesRef());
            ids.appendInt(1).appendInt(2).appendInt(3);
            try (
                EsqlQueryResponse response = new EsqlQueryResponse(
                    List.of(new ColumnInfoImpl("id", "integer", null), new ColumnInfoImpl("_source", "_source", null)),
                    List.of(new Page(ids.build(), sources.build())),
                    0,
                    0,
                    null,
                    false,
                    null,
                    false,
                    false,
                    randomZone(),
                    0L,
                    0L,
                    null
                )
            ) {
                String compact = Strings.toString(wrapAsToXContent(response), false, false);
                assertThat(
                    compact,
                    equalTo(
                        "{\"documents_found\":0,\"values_loaded\":0,\"rows_emitted\":0,\"bytes_read\":0,\"read_nanos\":0,"
                            + "\"read_cpu_nanos\":0,\"cpu_nanos\":0,\"driver_nanos\":0,"
                            + "\"search_load_nanos\":0,\"search_cpu_nanos\":0,\"search_waiting_nanos\":0,\"search_peak_memory_bytes\":0,"
                            + "\"columns\":[{\"name\":\"id\",\"type\":\"integer\"},{\"name\":\"_source\",\"type\":\"_source\"}],"
                            + "\"values\":[[1,"
                            + firstSource
                            + "],[2,"
                            + secondSource
                            + "],[3,{\"title\":\"third\"}]]}"
                    )
                );
                // Pretty printing can't copy the bytes as they are, so this goes through the token-by-token copy.
                assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo("""
                    {
                      "documents_found" : 0,
                      "values_loaded" : 0,
                      "rows_emitted" : 0,
                      "bytes_read" : 0,
                      "read_nanos" : 0,
                      "read_cpu_nanos" : 0,
                      "cpu_nanos" : 0,
                      "driver_nanos" : 0,
                      "search_load_nanos" : 0,
                      "search_cpu_nanos" : 0,
                      "search_waiting_nanos" : 0,
                      "search_peak_memory_bytes" : 0,
                      "columns" : [
                        {
                          "name" : "id",
                          "type" : "integer"
                        },
                        {
                          "name" : "_source",
                          "type" : "_source"
                        }
                      ],
                      "values" : [
                        [
                          1,
                          {
                            "title" : "first",
                            "nested" : {
                              "a" : [
                                1,
                                2,
                                {
                                  "b" : null
                                }
                              ]
                            }
                          }
                        ],
                        [
                          2,
                          {
                            "title" : "second"
                          }
                        ],
                        [
                          3,
                          {
                            "title" : "third"
                          }
                        ]
                      ]
                    }"""));
            }
        }
    }

    public void testNestedXContentAndValues() {
        try (
            LongBlock.Builder ttl = blockFactory.newLongBlockBuilder(2);
            BytesRefBlock.Builder name = blockFactory.newBytesRefBlockBuilder(2);
            LongBlock.Builder seen = blockFactory.newLongBlockBuilder(2)
        ) {
            ttl.appendLong(60).appendNull();
            name.appendBytesRef(new BytesRef("a.example"));
            name.beginPositionEntry()
                .appendBytesRef(new BytesRef("b.example"))
                .appendBytesRef(new BytesRef("c.example"))
                .endPositionEntry();
            seen.appendLong(0).appendNull();
            try (
                Page children = new Page(name.build(), seen.build(), ttl.build());
                BytesRefBlock.Builder answers = blockFactory.newBytesRefBlockBuilder(2)
            ) {
                CollectionContainerCodec.append(
                    answers,
                    new CollectionContainer(
                        List.of("name", "seen", "ttl"),
                        List.of(DataType.KEYWORD, DataType.DATETIME, DataType.LONG),
                        children
                    ),
                    blockFactory
                );
                answers.appendNull();
                try (
                    EsqlQueryResponse response = new EsqlQueryResponse(
                        List.of(new ColumnInfoImpl("answers", DataType.NESTED, null)),
                        List.of(new Page(answers.build())),
                        0,
                        0,
                        null,
                        false,
                        null,
                        false,
                        false,
                        ZoneOffset.UTC,
                        0L,
                        0L,
                        null
                    )
                ) {
                    String json = Strings.toString(wrapAsToXContent(response), false, false);
                    assertThat(
                        json,
                        containsString(
                            "\"columns\":[{\"name\":\"answers\",\"type\":\"nested\"}],\"values\":[[[{\"name\":\"a.example\","
                                + "\"seen\":\"1970-01-01T00:00:00.000Z\",\"ttl\":60},{\"name\":[\"b.example\",\"c.example\"]}]],[null]]"
                        )
                    );
                    assertThat(
                        getValuesList(response.values()),
                        equalTo(
                            List.of(
                                List.of(
                                    "[{\"name\":\"a.example\",\"seen\":\"1970-01-01T00:00:00.000Z\",\"ttl\":60},"
                                        + "{\"name\":[\"b.example\",\"c.example\"]}]"
                                ),
                                Collections.singletonList(null)
                            )
                        )
                    );
                }
            }
        }
    }

    public void testNestedXContentAndValuesRenderEachChildAsItsOwnColumn() throws IOException {
        List<String> names = List.of("f", "h", "t");
        List<DataType> types = List.of(DataType.FLATTENED, DataType.EXPONENTIAL_HISTOGRAM, DataType.TDIGEST);
        Map<String, Object> expected = new LinkedHashMap<>();
        try (
            BytesRefBlock.Builder flattened = blockFactory.newBytesRefBlockBuilder(1);
            ExponentialHistogramBlockBuilder histogram = blockFactory.newExponentialHistogramBlockBuilder(1);
            TDigestBlockBuilder tdigest = blockFactory.newTDigestBlockBuilder(1)
        ) {
            flattened.appendBytesRef(new BytesRef("{\"key\":\"value\"}"));
            histogram.append(EsqlTestUtils.randomExponentialHistogram());
            tdigest.appendTDigest(EsqlTestUtils.randomTDigest());
            try (Page children = new Page(flattened.build(), histogram.build(), tdigest.build())) {
                for (int field = 0; field < names.size(); field++) {
                    expected.put(names.get(field), renderedAsItsOwnColumn(types.get(field), children.getBlock(field)));
                }
                try (EsqlQueryResponse response = responseOfNestedValues(blockFactory, new CollectionContainer(names, types, children))) {
                    assertThat(expected.get("f"), equalTo(Map.of("key", "value")));
                    Map<String, Object> json = XContentHelper.convertToMap(
                        JsonXContent.jsonXContent,
                        Strings.toString(wrapAsToXContent(response), false, false),
                        true
                    );
                    assertThat(json.get("values"), equalTo(List.of(List.of(List.of(expected)))));
                    String text = (String) getValuesList(response.values()).get(0).get(0);
                    try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, text)) {
                        assertThat(parser.listOrderedMap(), equalTo(List.of(expected)));
                    }
                }
            }
        }
    }

    /** The rows of a merge hold the values of different branches, and each renders the children it holds, by their own types. */
    public void testNestedValuesOfOneColumnRenderTheChildrenEachHolds() throws IOException {
        try (
            Page orders = new Page(
                blockFactory.newConstantLongBlockWith(1, 1),
                blockFactory.newConstantBytesRefBlockWith(new BytesRef("a"), 1)
            );
            Page notes = new Page(blockFactory.newConstantBooleanBlockWith(true, 1), blockFactory.newConstantIntBlockWith(2, 1));
            EsqlQueryResponse response = responseOfNestedValues(
                blockFactory,
                new CollectionContainer(List.of("qty", "sku"), List.of(DataType.LONG, DataType.KEYWORD), orders),
                new CollectionContainer(List.of("flag", "qty"), List.of(DataType.BOOLEAN, DataType.INTEGER), notes)
            )
        ) {
            Map<String, Object> json = XContentHelper.convertToMap(
                JsonXContent.jsonXContent,
                Strings.toString(wrapAsToXContent(response), false, false),
                true
            );
            assertThat(
                json.get("values"),
                equalTo(List.of(List.of(List.of(Map.of("qty", 1, "sku", "a"))), List.of(List.of(Map.of("flag", true, "qty", 2)))))
            );
            List<List<Object>> text = getValuesList(response.values());
            assertThat(text.get(0).get(0), equalTo("[{\"qty\":1,\"sku\":\"a\"}]"));
            assertThat(text.get(1).get(0), equalTo("[{\"flag\":true,\"qty\":2}]"));
        }
    }

    public void testNestedXContentAndValuesDecodeUnderTheBreakerOfTheirBlock() {
        TestCircuitBreaker breaker = new TestCircuitBreaker();
        BlockFactory factory = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        try (
            Page children = new Page(factory.newConstantLongBlockWith(1, 1));
            EsqlQueryResponse response = responseOfNestedValues(
                factory,
                new CollectionContainer(List.of("n"), List.of(DataType.LONG), children)
            )
        ) {
            breaker.startBreaking();
            expectThrows(CircuitBreakingException.class, () -> Strings.toString(wrapAsToXContent(response), false, false));
            expectThrows(CircuitBreakingException.class, () -> getValuesList(response.values()));
            breaker.stopBreaking();
        }
    }

    private static EsqlQueryResponse responseOfNestedValues(BlockFactory factory, CollectionContainer... values) {
        try (BytesRefBlock.Builder column = factory.newBytesRefBlockBuilder(values.length)) {
            for (CollectionContainer value : values) {
                CollectionContainerCodec.append(column, value, factory);
            }
            return new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("n", DataType.NESTED, null)),
                List.of(new Page(column.build())),
                0,
                0,
                null,
                false,
                null,
                false,
                false,
                ZoneOffset.UTC,
                0L,
                0L,
                null
            );
        }
    }

    private static Object renderedAsItsOwnColumn(DataType type, Block block) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject().field("v");
            PositionToXContent.positionToXContent(new ColumnInfoImpl("v", type, null), block, ZoneOffset.UTC, new BytesRef())
                .positionToXContent(builder, ToXContent.EMPTY_PARAMS, 0);
            builder.endObject();
            return XContentHelper.convertToMap(BytesReference.bytes(builder), true, XContentType.JSON).v2().get("v");
        }
    }

    public void testNullColumnsXContentDropNulls() {
        try (
            EsqlQueryResponse response = new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("foo", "integer", null), new ColumnInfoImpl("all_null", "integer", null)),
                List.of(new Page(blockFactory.newIntArrayVector(new int[] { 40, 80 }, 2).asBlock(), blockFactory.newConstantNullBlock(2))),
                1,
                3,
                null,
                false,
                null,
                false,
                false,
                randomZone(),
                0L,
                0L,
                null
            )
        ) {
            assertThat(
                Strings.toString(
                    wrapAsToXContent(response),
                    new ToXContent.MapParams(Map.of(DROP_NULL_COLUMNS_OPTION, "true")),
                    true,
                    false
                ),
                equalTo("""
                    {
                      "documents_found" : 1,
                      "values_loaded" : 3,
                      "rows_emitted" : 0,
                      "bytes_read" : 0,
                      "read_nanos" : 0,
                      "read_cpu_nanos" : 0,
                      "cpu_nanos" : 0,
                      "driver_nanos" : 0,
                      "search_load_nanos" : 0,
                      "search_cpu_nanos" : 0,
                      "search_waiting_nanos" : 0,
                      "search_peak_memory_bytes" : 0,
                      "all_columns" : [
                        {
                          "name" : "foo",
                          "type" : "integer"
                        },
                        {
                          "name" : "all_null",
                          "type" : "integer"
                        }
                      ],
                      "columns" : [
                        {
                          "name" : "foo",
                          "type" : "integer"
                        }
                      ],
                      "values" : [
                        [
                          40
                        ],
                        [
                          80
                        ]
                      ]
                    }""")
            );
        }
    }

    /**
     * This is a paranoid test to make sure the {@link Block}s produced by {@link Block.Builder}
     * that contain only {@code null} entries are properly recognized by the {@link EsqlQueryResponse#DROP_NULL_COLUMNS_OPTION}.
     */
    public void testNullColumnsFromBuilderXContentDropNulls() {
        try (IntBlock.Builder b = blockFactory.newIntBlockBuilder(2)) {
            b.appendNull();
            b.appendNull();
            try (
                EsqlQueryResponse response = new EsqlQueryResponse(
                    List.of(new ColumnInfoImpl("foo", "integer", null), new ColumnInfoImpl("all_null", "integer", null)),
                    List.of(new Page(blockFactory.newIntArrayVector(new int[] { 40, 80 }, 2).asBlock(), b.build())),
                    1,
                    3,
                    null,
                    false,
                    null,
                    false,
                    false,
                    randomZone(),
                    0L,
                    0L,
                    null
                )
            ) {
                assertThat(
                    Strings.toString(
                        wrapAsToXContent(response),
                        new ToXContent.MapParams(Map.of(DROP_NULL_COLUMNS_OPTION, "true")),
                        true,
                        false
                    ),
                    equalTo("""
                        {
                          "documents_found" : 1,
                          "values_loaded" : 3,
                          "rows_emitted" : 0,
                          "bytes_read" : 0,
                          "read_nanos" : 0,
                          "read_cpu_nanos" : 0,
                          "cpu_nanos" : 0,
                          "driver_nanos" : 0,
                          "search_load_nanos" : 0,
                          "search_cpu_nanos" : 0,
                          "search_waiting_nanos" : 0,
                          "search_peak_memory_bytes" : 0,
                          "all_columns" : [
                            {
                              "name" : "foo",
                              "type" : "integer"
                            },
                            {
                              "name" : "all_null",
                              "type" : "integer"
                            }
                          ],
                          "columns" : [
                            {
                              "name" : "foo",
                              "type" : "integer"
                            }
                          ],
                          "values" : [
                            [
                              40
                            ],
                            [
                              80
                            ]
                          ]
                        }""")
                );
            }
        }
    }

    private EsqlQueryResponse simple(boolean columnar) {
        return simple(columnar, false);
    }

    private EsqlQueryResponse simple(boolean columnar, boolean async) {
        return new EsqlQueryResponse(
            List.of(new ColumnInfoImpl("foo", "integer", null)),
            List.of(new Page(blockFactory.newIntArrayVector(new int[] { 40, 80 }, 2).asBlock())),
            3,
            100,
            null,
            columnar,
            async,
            randomZone(),
            0L,
            0L,
            null
        );
    }

    public void testProfileXContent() {
        TransportVersion minimumVersion = EsqlQueryResponseProfileTests.randomMinimumVersion();

        try (
            EsqlQueryResponse response = new EsqlQueryResponse(
                List.of(new ColumnInfoImpl("foo", "integer", null)),
                List.of(new Page(blockFactory.newIntArrayVector(new int[] { 40, 80 }, 2).asBlock())),
                10,
                100,
                new EsqlQueryResponse.Profile(
                    List.of(
                        new DriverProfile(
                            "test",
                            "elasticsearch",
                            "node-1",
                            1723489812649L,
                            1723489819929L,
                            20021,
                            20000,
                            20010,
                            12,
                            List.of(new OperatorStatus("asdf", new AbstractPageMappingOperator.Status(10021, 10, 111, 222))),
                            DriverSleeps.empty()
                        )
                    ),
                    List.of(new PlanProfile("test", "elasticsearch", "node-1", "plan tree", null, null)),
                    minimumVersion
                ),
                false,
                false,
                randomZone(),
                0L,
                0L,
                null
            );
        ) {
            assertThat(Strings.toString(wrapAsToXContent(response), true, false), equalTo(LoggerMessageFormat.format("""
                {
                  "documents_found" : 10,
                  "values_loaded" : 100,
                  "rows_emitted" : 0,
                  "bytes_read" : 0,
                  "read_nanos" : 0,
                  "read_cpu_nanos" : 0,
                  "cpu_nanos" : 0,
                  "driver_nanos" : 0,
                  "search_load_nanos" : 0,
                  "search_cpu_nanos" : 0,
                  "search_waiting_nanos" : 0,
                  "search_peak_memory_bytes" : 0,
                  "columns" : [
                    {
                      "name" : "foo",
                      "type" : "integer"
                    }
                  ],
                  "values" : [
                    [
                      40
                    ],
                    [
                      80
                    ]
                  ],
                  "profile" : {
                    "drivers" : [
                      {
                        "description" : "test",
                        "cluster_name" : "elasticsearch",
                        "node_name" : "node-1",
                        "kind" : "test",
                        "start_millis" : 1723489812649,
                        "stop_millis" : 1723489819929,
                        "took_nanos" : 20021,
                        "cpu_nanos" : 20000,
                        "driver_nanos" : 20010,
                        "documents_found" : 0,
                        "values_loaded" : 0,
                        "rows_emitted" : 222,
                        "bytes_read" : 0,
                        "read_nanos" : 0,
                        "read_cpu_nanos" : 0,
                        "iterations" : 12,
                        "operators" : [
                          {
                            "operator" : "asdf",
                            "status" : {
                              "process_nanos" : 10021,
                              "pages_processed" : 10,
                              "rows_received" : 111,
                              "rows_emitted" : 222
                            }
                          }
                        ],
                        "sleeps" : {
                          "counts" : { },
                          "first" : [ ],
                          "last" : [ ]
                        }
                      }
                    ],
                    "plans" : [
                      {
                        "description" : "test",
                        "cluster_name" : "elasticsearch",
                        "node_name" : "node-1",
                        "kind" : "test",
                        "plan" : "plan tree"
                      }
                    ],
                    "minimumTransportVersion" : {}
                  }
                }""", minimumVersion == null ? "null" : minimumVersion.id())));
        }
    }

    private record ExternalStatus(long bytesRead) implements Operator.Status, CapturingExternalSourceStatus {
        private static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Operator.Status.class,
            "test_external",
            in -> new ExternalStatus(in.readVLong())
        );

        @Override
        public Map<String, List<Map<String, Object>>> capturedSourceMetadata() {
            return Map.of();
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.minimumCompatible();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(bytesRead);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return builder.startObject().field("bytes_read", bytesRead).endObject();
        }
    }

    @Override
    protected void dispose(EsqlQueryResponse esqlQueryResponse) {
        esqlQueryResponse.close();
    }

    // Tests for response::column
    public void testColumns() {
        var intBlk1 = blockFactory.newIntArrayVector(new int[] { 10, 20 }, 2).asBlock();
        var intBlk2 = blockFactory.newIntArrayVector(new int[] { 30, 40, 50 }, 3).asBlock();
        var longBlk1 = blockFactory.newLongArrayVector(new long[] { 100L, 200L }, 2).asBlock();
        var longBlk2 = blockFactory.newLongArrayVector(new long[] { 300L, 400L, 500L }, 3).asBlock();
        var columnInfo = List.of(new ColumnInfoImpl("foo", "integer", null), new ColumnInfoImpl("bar", "long", null));
        var pages = List.of(new Page(intBlk1, longBlk1), new Page(intBlk2, longBlk2));
        try (var response = new EsqlQueryResponse(columnInfo, pages, 0, 0, null, false, null, false, false, randomZone(), 0L, 0L, null)) {
            assertThat(columnValues(response.column(0)), contains(10, 20, 30, 40, 50));
            assertThat(columnValues(response.column(1)), contains(100L, 200L, 300L, 400L, 500L));
            expectThrows(IllegalArgumentException.class, () -> response.column(-1));
            expectThrows(IllegalArgumentException.class, () -> response.column(2));
        }
    }

    public void testColumnsIllegalArg() {
        var intBlk1 = blockFactory.newIntArrayVector(new int[] { 10 }, 1).asBlock();
        var columnInfo = List.of(new ColumnInfoImpl("foo", "integer", null));
        var pages = List.of(new Page(intBlk1));
        try (var response = new EsqlQueryResponse(columnInfo, pages, 0, 0, null, false, null, false, false, randomZone(), 0L, 0L, null)) {
            expectThrows(IllegalArgumentException.class, () -> response.column(-1));
            expectThrows(IllegalArgumentException.class, () -> response.column(1));
        }
    }

    public void testColumnsWithNull() {
        IntBlock blk1, blk2, blk3;
        try (
            var bb1 = blockFactory.newIntBlockBuilder(2);
            var bb2 = blockFactory.newIntBlockBuilder(4);
            var bb3 = blockFactory.newIntBlockBuilder(4)
        ) {
            blk1 = bb1.appendInt(10).appendNull().build();
            blk2 = bb2.appendInt(30).appendNull().appendNull().appendInt(60).build();
            blk3 = bb3.appendNull().appendInt(80).appendInt(90).appendNull().build();
        }
        var columnInfo = List.of(new ColumnInfoImpl("foo", "integer", null));
        var pages = List.of(new Page(blk1), new Page(blk2), new Page(blk3));
        try (var response = new EsqlQueryResponse(columnInfo, pages, 0, 0, null, false, null, false, false, randomZone(), 0L, 0L, null)) {
            assertThat(columnValues(response.column(0)), contains(10, null, 30, null, null, 60, null, 80, 90, null));
            expectThrows(IllegalArgumentException.class, () -> response.column(-1));
            expectThrows(IllegalArgumentException.class, () -> response.column(2));
        }
    }

    public void testColumnsWithMultiValue() {
        IntBlock blk1, blk2, blk3;
        try (
            var bb1 = blockFactory.newIntBlockBuilder(2);
            var bb2 = blockFactory.newIntBlockBuilder(4);
            var bb3 = blockFactory.newIntBlockBuilder(4)
        ) {
            blk1 = bb1.beginPositionEntry().appendInt(10).appendInt(20).endPositionEntry().appendNull().build();
            blk2 = bb2.beginPositionEntry().appendInt(40).appendInt(50).endPositionEntry().build();
            blk3 = bb3.appendNull().appendInt(70).appendInt(80).appendNull().build();
        }
        var columnInfo = List.of(new ColumnInfoImpl("foo", "integer", null));
        var pages = List.of(new Page(blk1), new Page(blk2), new Page(blk3));
        try (var response = new EsqlQueryResponse(columnInfo, pages, 0, 0, null, false, null, false, false, randomZone(), 0L, 0L, null)) {
            assertThat(columnValues(response.column(0)), contains(List.of(10, 20), null, List.of(40, 50), null, 70, 80, null));
            expectThrows(IllegalArgumentException.class, () -> response.column(-1));
            expectThrows(IllegalArgumentException.class, () -> response.column(2));
        }
    }

    public void testDatesWithTimezone() {
        LongBlock blk11, blk12, blk21, blk22;
        try (
            var bb11 = blockFactory.newLongBlockBuilder(2);
            var bb12 = blockFactory.newLongBlockBuilder(4);
            var bb21 = blockFactory.newLongBlockBuilder(2);
            var bb22 = blockFactory.newLongBlockBuilder(4)
        ) {
            blk11 = bb11.appendLong(dateTimeToLong("2007-12-03T10:15:30+01:00")).appendNull().build();
            blk12 = bb12.beginPositionEntry()
                .appendLong(dateTimeToLong("2007-12-03T10:15:30Z"))
                .appendLong(dateTimeToLong("2007-12-03T10:15:30+01:00"))
                .endPositionEntry()
                .build();
            blk21 = bb21.appendLong(dateNanosToLong("2007-12-03T10:15:30.123456789+01:00")).appendNull().build();
            blk22 = bb22.beginPositionEntry()
                .appendLong(dateNanosToLong("2007-12-03T10:15:30.1234Z"))
                .appendLong(dateNanosToLong("2007-12-03T10:15:30+01:00"))
                .endPositionEntry()
                .build();
        }
        var columnInfo = List.of(new ColumnInfoImpl("foo", "date", null), new ColumnInfoImpl("bar", "date_nanos", null));
        var pages = List.of(new Page(blk11, blk21), new Page(blk12, blk22));
        try (
            var response = new EsqlQueryResponse(
                columnInfo,
                pages,
                0,
                0,
                null,
                false,
                null,
                false,
                false,
                ZoneId.of("Europe/Paris"),
                0L,
                0L,
                null
            )
        ) {
            assertThat(
                columnValues(response.column(0)),
                contains("2007-12-03T10:15:30.000+01:00", null, List.of("2007-12-03T11:15:30.000+01:00", "2007-12-03T10:15:30.000+01:00"))
            );
            assertThat(
                columnValues(response.column(1)),
                contains(
                    "2007-12-03T10:15:30.123456789+01:00",
                    null,
                    List.of("2007-12-03T11:15:30.1234+01:00", "2007-12-03T10:15:30.000+01:00")
                )
            );

            var rowValues = getValuesList(response.rows());
            var valValues = getValuesList(response.values());
            // Ensure they're identical
            for (int i = 0; i < rowValues.size(); i++) {
                assertThat(rowValues.get(i), equalTo(valValues.get(i)));
            }
            assertThat(rowValues.get(0), contains("2007-12-03T10:15:30.000+01:00", "2007-12-03T10:15:30.123456789+01:00"));
            assertThat(rowValues.get(1), contains(null, null));
            assertThat(
                rowValues.get(2),
                contains(
                    List.of("2007-12-03T11:15:30.000+01:00", "2007-12-03T10:15:30.000+01:00"),
                    List.of("2007-12-03T11:15:30.1234+01:00", "2007-12-03T10:15:30.000+01:00")
                )
            );
        }
    }

    public void testRowValues() {
        for (int times = 0; times < 10; times++) {
            int numColumns = randomIntBetween(1, 10);
            List<ColumnInfoImpl> columns = randomList(numColumns, numColumns, this::randomColumnInfo);
            int noPages = randomIntBetween(1, 20);
            List<Page> pages = randomList(noPages, noPages, () -> randomPage(columns));
            try (var resp = new EsqlQueryResponse(columns, pages, 0, 0, null, false, "", false, false, ZoneOffset.UTC, 0L, 0L, null)) {
                var rowValues = getValuesList(resp.rows());
                var valValues = getValuesList(resp.values());
                for (int i = 0; i < rowValues.size(); i++) {
                    assertThat(rowValues.get(i), equalTo(valValues.get(i)));
                }
            }
        }
    }

    static List<List<Object>> getValuesList(Iterator<Iterator<Object>> values) {
        var valuesList = new ArrayList<List<Object>>();
        values.forEachRemaining(row -> {
            var rowValues = new ArrayList<>();
            row.forEachRemaining(rowValues::add);
            valuesList.add(rowValues);
        });
        return valuesList;
    }

    static List<List<Object>> getValuesList(Iterable<Iterable<Object>> values) {
        var valuesList = new ArrayList<List<Object>>();
        values.forEach(row -> {
            var rowValues = new ArrayList<>();
            row.forEach(rowValues::add);
            valuesList.add(rowValues);
        });
        return valuesList;
    }

    static List<Object> columnValues(Iterator<Object> values) {
        List<Object> l = new ArrayList<>();
        values.forEachRemaining(l::add);
        return l;
    }

    /**
     * Converts a list of values to Pages so that we can parse from xcontent, so we
     * can test round tripping. This is functionally the inverse of {@link PositionToXContent}.
     */
    static Page valuesToPage(BlockFactory blockFactory, List<ColumnInfoImpl> columns, List<List<Object>> values) {
        List<DataType> dataTypes = columns.stream().map(ColumnInfoImpl::type).toList();
        List<Block.Builder> results = dataTypes.stream()
            .map(c -> PlannerUtils.toElementType(c).newBlockBuilder(values.size(), blockFactory))
            .toList();

        for (List<Object> row : values) {
            for (int c = 0; c < row.size(); c++) {
                var builder = results.get(c);
                var value = row.get(c);
                switch (dataTypes.get(c)) {
                    case UNSIGNED_LONG -> ((LongBlock.Builder) builder).appendLong(longToUnsignedLong(((Number) value).longValue(), true));
                    case LONG, COUNTER_LONG -> ((LongBlock.Builder) builder).appendLong(((Number) value).longValue());
                    case INTEGER, COUNTER_INTEGER -> ((IntBlock.Builder) builder).appendInt(((Number) value).intValue());
                    case DOUBLE, COUNTER_DOUBLE -> ((DoubleBlock.Builder) builder).appendDouble(((Number) value).doubleValue());
                    case KEYWORD, TEXT -> ((BytesRefBlock.Builder) builder).appendBytesRef(new BytesRef(value.toString()));
                    case UNSUPPORTED -> ((BytesRefBlock.Builder) builder).appendNull();
                    case IP -> ((BytesRefBlock.Builder) builder).appendBytesRef(stringToIP(value.toString()));
                    case DATETIME -> {
                        long longVal = dateTimeToLong(value.toString());
                        ((LongBlock.Builder) builder).appendLong(longVal);
                    }
                    case DATE_NANOS -> {
                        long longVal = dateNanosToLong(value.toString());
                        ((LongBlock.Builder) builder).appendLong(longVal);
                    }
                    case BOOLEAN -> ((BooleanBlock.Builder) builder).appendBoolean(((Boolean) value));
                    case NULL -> builder.appendNull();
                    case VERSION -> ((BytesRefBlock.Builder) builder).appendBytesRef(stringToVersion(new BytesRef(value.toString())));
                    case SOURCE -> {
                        @SuppressWarnings("unchecked")
                        Map<String, ?> o = (Map<String, ?>) value;
                        try {
                            try (XContentBuilder sourceBuilder = JsonXContent.contentBuilder()) {
                                sourceBuilder.map(o);
                                ((BytesRefBlock.Builder) builder).appendBytesRef(BytesReference.bytes(sourceBuilder).toBytesRef());
                            }
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    }
                    case FLATTENED -> {
                        @SuppressWarnings("unchecked")
                        Map<String, ?> o = (Map<String, ?>) value;
                        try {
                            try (XContentBuilder flattenedBuilder = JsonXContent.contentBuilder()) {
                                flattenedBuilder.map(o);
                                ((BytesRefBlock.Builder) builder).appendBytesRef(BytesReference.bytes(flattenedBuilder).toBytesRef());
                            }
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    }
                    case GEO_POINT, GEO_SHAPE -> {
                        BytesRef wkb = stringToGeo(value.toString());
                        ((BytesRefBlock.Builder) builder).appendBytesRef(wkb);
                    }
                    case CARTESIAN_POINT, CARTESIAN_SHAPE -> {
                        BytesRef wkb = stringToSpatial(value.toString());
                        ((BytesRefBlock.Builder) builder).appendBytesRef(wkb);
                    }
                    case GEOHASH -> ((LongBlock.Builder) builder).appendLong(Geohash.longEncode(value.toString()));
                    case GEOTILE -> ((LongBlock.Builder) builder).appendLong(GeoTileUtils.longEncode(value.toString()));
                    case GEOHEX -> ((LongBlock.Builder) builder).appendLong(H3.stringToH3(value.toString()));
                    case AGGREGATE_METRIC_DOUBLE -> {
                        BlockLoader.AggregateMetricDoubleBuilder aggBuilder = (BlockLoader.AggregateMetricDoubleBuilder) builder;
                        aggBuilder.min().appendDouble(((Number) value).doubleValue());
                        aggBuilder.max().appendDouble(((Number) value).doubleValue());
                        aggBuilder.sum().appendDouble(((Number) value).doubleValue());
                        aggBuilder.count().appendInt(((Number) value).intValue());
                    }
                    case DENSE_VECTOR -> {
                        FloatBlock.Builder floatBuilder = (FloatBlock.Builder) builder;
                        List<?> vector = (List<?>) value;
                        floatBuilder.beginPositionEntry();
                        for (Object v : vector) {
                            switch (v) {
                                // XContentParser may retrieve Double values - we convert them to Float if needed
                                case Double d -> floatBuilder.appendFloat(d.floatValue());
                                case Float f -> floatBuilder.appendFloat(f);
                                default -> fail("Unexpected dense_vector value type: " + v.getClass());
                            }
                        }
                        floatBuilder.endPositionEntry();
                    }
                    case TSID_DATA_TYPE -> {
                        // This has been added just to test a round trip. In reality, TSID should never be taken from XContent
                        byte[] decode = Base64.getUrlDecoder().decode(value.toString());
                        ((BytesRefBlock.Builder) builder).appendBytesRef(new BytesRef(decode));
                    }
                    case EXPONENTIAL_HISTOGRAM -> {
                        ExponentialHistogramBlockBuilder expHistoBuilder = (ExponentialHistogramBlockBuilder) builder;
                        Map<String, Object> serializedHisto = Types.forciblyCast(value);
                        ExponentialHistogram parsed = ExponentialHistogramXContent.parseForTesting(serializedHisto);
                        if (parsed == null) {
                            expHistoBuilder.appendNull();
                        } else {
                            expHistoBuilder.append(parsed);
                        }
                    }
                    case DATE_RANGE -> {
                        BlockLoader.LongRangeBuilder b = (BlockLoader.LongRangeBuilder) builder;
                        var ll = parseDateRange(value.toString(), ZoneOffset.UTC);
                        b.from().appendLong(ll.from());
                        b.to().appendLong(ll.to());
                    }
                    case DOUBLE_RANGE -> {
                        BlockLoader.DoubleRangeBuilder b = (BlockLoader.DoubleRangeBuilder) builder;
                        var range = parseDoubleRange(value.toString());
                        b.from().appendDouble(range.from());
                        b.to().appendDouble(range.to());
                    }
                    case TDIGEST -> {
                        TDigestBlockBuilder tDigestBlockBuilder = (TDigestBlockBuilder) builder;
                        String json = Types.forciblyCast(value);
                        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
                            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                                throw new IllegalArgumentException("Expected START_OBJECT but found: " + parser.currentToken());
                            }
                            parser.nextToken();
                            TDigestParser.ParsedTDigest parsed = TDigestParser.parse(
                                "serialized_block",
                                parser,
                                (a, b) -> new UnsupportedOperationException("failed parsing tdigest"),
                                (x, y, z) -> new UnsupportedOperationException("failed parsing tdigest")
                            );
                            if (parsed == null) {
                                tDigestBlockBuilder.appendNull();
                            } else {
                                TDigestHolder tdigest = new TDigestHolder();
                                tdigest.reset(
                                    EncodedTDigest.encodeCentroids(parsed.centroids(), parsed.counts()),
                                    parsed.min(),
                                    parsed.max(),
                                    parsed.sum(),
                                    parsed.count()
                                );
                                tDigestBlockBuilder.appendTDigest(tdigest);
                            }
                        } catch (UnsupportedOperationException | IOException e) {
                            fail("Unable to parse TDigestBlockBuilder: " + e.getMessage());
                        }
                    }
                    case HISTOGRAM -> {
                        BytesRefBlock.Builder bytesRefBuilder = (BytesRefBlock.Builder) builder;
                        String json = Types.forciblyCast(value);
                        // This parser doesn't return null; it throws on error, so we don't need to handle a null return
                        bytesRefBuilder.appendBytesRef(CsvTestUtils.parseHistogram(json));
                    }
                }
            }
        }
        return new Page(results.stream().map(Block.Builder::build).toArray(Block[]::new));
    }
}
