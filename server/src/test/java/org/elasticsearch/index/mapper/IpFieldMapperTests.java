/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.script.IpFieldScript;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class IpFieldMapperTests extends MapperTestCase {

    @Override
    protected Object getSampleValueForDocument() {
        return "::1";
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", "ip");
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck("doc_values", b -> b.field("doc_values", false));
        checker.registerIgnoredParameter("multi_value");
        // Only a columnar index accepts it; testBloomFilterParameterCannotBeUpdated covers the conflict.
        checker.registerIgnoredParameter("bloom_filter");
        checker.registerIgnoredParameter("nullability");
        checker.registerIgnoredParameter("on_failure");
        checker.registerConflictCheck("index", b -> b.field("index", false));
        checker.registerConflictCheck("store", b -> b.field("store", true));
        checker.registerConflictCheck("null_value", b -> b.field("null_value", "::1"));
        registerDimensionChecks(checker);
        registerScriptChecks(checker);
    }

    public void testExistsQueryDocValuesDisabled() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("doc_values", false);
        }));
        assertExistsQuery(mapperService);
        assertParseMinimalWarnings();
    }

    public void testAggregationsDocValuesDisabled() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("doc_values", false);
        }));
        assertAggregatableConsistency(mapperService.fieldType("field"));
    }

    public void testDefaults() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "::1")));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        IndexableField pointField = fields.get(0);
        assertEquals(1, pointField.fieldType().pointIndexDimensionCount());
        assertEquals(16, pointField.fieldType().pointNumBytes());
        assertFalse(pointField.fieldType().stored());
        assertEquals(new BytesRef(InetAddressPoint.encode(InetAddresses.forString("::1"))), pointField.binaryValue());
        IndexableField dvField = fields.get(1);
        assertEquals(DocValuesType.SORTED_SET, dvField.fieldType().docValuesType());
        assertEquals(new BytesRef(InetAddressPoint.encode(InetAddresses.forString("::1"))), dvField.binaryValue());
        assertFalse(dvField.fieldType().stored());
    }

    public void testDefaultsColumnarMode() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "::1")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");

        assertEquals(1, fields.size());

        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.NONE));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertThat(fieldType.docValuesType(), equalTo(DocValuesType.BINARY));
    }

    public void testIPv6WithMaxHextets() throws Exception {
        // IPv6 addresses starting with "::" followed by exactly 7 hextets.
        // These are valid addresses that should be indexed correctly.
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        final String[] ipAddresses = {
            "::1:2:3:4:5:6:7",
            "::ffff:ffff:ffff:ffff:ffff:ffff:ffff",
            "::1:0:0:0:0:0:1",
            "::0:0:0:0:0:0:1",
            "::1:1:1:1:1:1:1" };

        for (final String ipAddress : ipAddresses) {
            final ParsedDocument doc = mapper.parse(source(b -> b.field("field", ipAddress)));

            final List<IndexableField> fields = doc.rootDoc().getFields("field");
            assertEquals(2, fields.size());
            final IndexableField pointField = fields.get(0);
            assertEquals(new BytesRef(InetAddressPoint.encode(InetAddresses.forString(ipAddress))), pointField.binaryValue());
            final IndexableField dvField = fields.get(1);
            assertEquals(new BytesRef(InetAddressPoint.encode(InetAddresses.forString(ipAddress))), dvField.binaryValue());
        }
    }

    public void testNoDocValues() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "ip");
            b.field("doc_values", false);
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "::1")));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        IndexableField pointField = fields.get(0);
        assertEquals(1, pointField.fieldType().pointIndexDimensionCount());
        assertEquals(new BytesRef(InetAddressPoint.encode(InetAddresses.forString("::1"))), pointField.binaryValue());

        fields = doc.rootDoc().getFields(FieldNamesFieldMapper.NAME);
        assertEquals(1, fields.size());
        assertEquals("field", fields.get(0).stringValue());

        FieldMapper m = (FieldMapper) mapper.mappers().getMapper("field");
        Query existsQuery = m.fieldType().existsQuery(null);
        assertEquals(new TermQuery(new Term(FieldNamesFieldMapper.NAME, "field")), existsQuery);
    }

    public void testStore() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "ip");
            b.field("store", true);
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "::1")));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(3, fields.size());
        IndexableField pointField = fields.get(0);
        assertEquals(1, pointField.fieldType().pointIndexDimensionCount());
        IndexableField dvField = fields.get(1);
        assertEquals(DocValuesType.SORTED_SET, dvField.fieldType().docValuesType());
        IndexableField storedField = fields.get(2);
        assertTrue(storedField.fieldType().stored());
        assertEquals(new BytesRef(InetAddressPoint.encode(InetAddress.getByName("::1"))), storedField.binaryValue());
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return true;
    }

    @Override
    protected List<ExampleMalformedValue> exampleMalformedValues() {
        return List.of(exampleMalformedValue(":1").errorMatches("':1' is not an IP string literal"));
    }

    public void testLegacyIndexRespectsDocValuesFalse() throws IOException {
        MapperService service = createMapperService(IndexVersion.fromId(5000099), fieldMapping(b -> {
            b.field("type", "ip");
            b.field("doc_values", false);
        }));
        MappedFieldType ft = service.fieldType("field");
        assertFalse(ft.hasDocValues());
        assertEquals(IndexType.NONE, ft.indexType());
        SearchExecutionContext context = createSearchExecutionContext(service);
        Exception e = expectThrows(IllegalArgumentException.class, () -> ft.termQuery("192.168.0.1", context));
        assertThat(e.getMessage(), containsString("of legacy index since it does not have doc values"));
    }

    public void testNullValue() throws IOException {

        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        ParsedDocument doc = mapper.parse(source(b -> b.nullField("field")));
        assertThat(doc.rootDoc().getFields("field"), empty());

        mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "ip");
            b.field("null_value", "::1");
        }));

        doc = mapper.parse(source(b -> b.nullField("field")));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        IndexableField pointField = fields.get(0);
        assertEquals(1, pointField.fieldType().pointIndexDimensionCount());
        assertEquals(16, pointField.fieldType().pointNumBytes());
        assertFalse(pointField.fieldType().stored());
        assertEquals(new BytesRef(InetAddressPoint.encode(InetAddresses.forString("::1"))), pointField.binaryValue());
        IndexableField dvField = fields.get(1);
        assertEquals(DocValuesType.SORTED_SET, dvField.fieldType().docValuesType());
        assertEquals(new BytesRef(InetAddressPoint.encode(InetAddresses.forString("::1"))), dvField.binaryValue());
        assertFalse(dvField.fieldType().stored());

        mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "ip");
            b.nullField("null_value");
        }));

        doc = mapper.parse(source(b -> b.nullField("field")));
        assertThat(doc.rootDoc().getFields("field"), empty());

        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(IndexVersion.current(), fieldMapping(b -> {
                b.field("type", "ip");
                b.field("null_value", ":1");
            }))
        );
        assertEquals(
            e.getMessage(),
            "Failed to parse mapping: Error parsing [null_value] on field [field]: ':1' is not an IP string literal."
        );

        createDocumentMapper(IndexVersions.V_7_9_0, fieldMapping(b -> {
            b.field("type", "ip");
            b.field("null_value", ":1");
        }));
        assertWarnings("Error parsing [:1] as IP in [null_value] on field [field]); [null_value] will be ignored");
    }

    public void testDimension() throws IOException {
        // Test default setting
        MapperService mapperService = createMapperService(fieldMapping(b -> minimalMapping(b)));
        IpFieldMapper.IpFieldType ft = (IpFieldMapper.IpFieldType) mapperService.fieldType("field");
        assertFalse(ft.isDimension());

        assertDimension(true, IpFieldMapper.IpFieldType::isDimension);
        assertDimension(false, IpFieldMapper.IpFieldType::isDimension);

        assertTimeSeriesIndexing();
    }

    public void testDimensionIndexedAndDocvalues() {
        {
            Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
                minimalMapping(b);
                b.field("time_series_dimension", true).field("index", false).field("doc_values", false);
            })));
            assertThat(e.getCause().getMessage(), containsString("Field [time_series_dimension] requires that [doc_values] is true"));
        }
        {
            Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
                minimalMapping(b);
                b.field("time_series_dimension", true).field("index", true).field("doc_values", false);
            })));
            assertThat(e.getCause().getMessage(), containsString("Field [time_series_dimension] requires that [doc_values] is true"));
        }
    }

    public void testDimensionMultiValuedFieldTSDB() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", true);
        }), IndexMode.TIME_SERIES);

        ParsedDocument doc = mapper.parse(source(null, b -> {
            b.array("field", "192.168.1.1", "192.168.1.1");
            b.field("@timestamp", Instant.now());
        }, TimeSeriesRoutingHashFieldMapper.encode(randomInt())));
        assertThat(doc.docs().get(0).getFields("field"), hasSize(greaterThan(1)));
    }

    public void testDimensionMultiValuedFieldNonTSDB() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", true);
        }), randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB));

        ParsedDocument doc = mapper.parse(source(b -> {
            b.array("field", "192.168.1.1", "192.168.1.1");
            b.field("@timestamp", Instant.now());
        }));
        assertThat(doc.docs().get(0).getFields("field"), hasSize(greaterThan(1)));
    }

    public void testTimeSeriesHonorsIndexAndDocValues() throws IOException {
        final List<IndexVersion> indexVersions = List.of(
            IndexVersions.TIME_SERIES_IP_SKIPPERS_HONOR_INDEX_AND_DOC_VALUES_BACKPORT_9_4,
            IndexVersions.TIME_SERIES_IP_SKIPPERS_HONOR_INDEX_AND_DOC_VALUES_BACKPORT_9_5,
            IndexVersions.TIME_SERIES_IP_SKIPPERS_HONOR_INDEX_AND_DOC_VALUES,
            IndexVersionUtils.randomVersionBetween(IndexVersions.TIME_SERIES_IP_SKIPPERS_HONOR_INDEX_AND_DOC_VALUES, IndexVersion.current())
        );
        for (IndexVersion indexVersion : indexVersions) {
            assertTimeSeriesIndexTypes(
                indexVersion,
                (indexed, docValues) -> indexed == false && docValues ? IndexType.skippers() : IndexType.points(indexed, docValues)
            );
        }
    }

    public void testTimeSeriesKeepsSkippersOnOlderIndices() throws IOException {
        final IndexVersion lastBefore94Backport = IndexVersionUtils.getPreviousVersion(
            IndexVersions.TIME_SERIES_IP_SKIPPERS_HONOR_INDEX_AND_DOC_VALUES_BACKPORT_9_4
        );
        final IndexVersion lastBefore95Backport = IndexVersionUtils.getPreviousVersion(
            IndexVersions.TIME_SERIES_IP_SKIPPERS_HONOR_INDEX_AND_DOC_VALUES_BACKPORT_9_5
        );
        final IndexVersion lastBeforeFix = IndexVersionUtils.getPreviousVersion(
            IndexVersions.TIME_SERIES_IP_SKIPPERS_HONOR_INDEX_AND_DOC_VALUES
        );
        final List<IndexVersion> indexVersions = List.of(
            IndexVersions.TIME_SERIES_ALL_FIELDS_USE_SKIPPERS,
            IndexVersionUtils.randomVersionBetween(IndexVersions.TIME_SERIES_ALL_FIELDS_USE_SKIPPERS, lastBefore94Backport),
            lastBefore94Backport,
            IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES,
            IndexVersionUtils.randomVersionBetween(IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES, lastBefore95Backport),
            lastBefore95Backport,
            IndexVersions.COLUMNAR_DOC_VALUES_CODEC_FEATURE_FLAG,
            IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_DOC_VALUES_CODEC_FEATURE_FLAG, lastBeforeFix),
            lastBeforeFix
        );
        for (IndexVersion indexVersion : indexVersions) {
            assertTimeSeriesIndexTypes(indexVersion, (indexed, docValues) -> IndexType.skippers());
        }
    }

    private void assertTimeSeriesIndexTypes(IndexVersion indexVersion, BiFunction<Boolean, Boolean, IndexType> expectedIndexType)
        throws IOException {
        for (boolean dimension : new boolean[] { true, false }) {
            for (boolean indexed : new boolean[] { true, false }) {
                for (boolean docValues : new boolean[] { true, false }) {
                    if (dimension && docValues == false) {
                        continue;
                    }
                    assertTimeSeriesIndexType(indexVersion, dimension, indexed, docValues, expectedIndexType.apply(indexed, docValues));
                }
            }
        }
    }

    private void assertTimeSeriesIndexType(
        IndexVersion indexVersion,
        boolean dimension,
        boolean indexed,
        boolean docValues,
        IndexType expected
    ) throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dim")
            .build();
        final MapperService mapperService = createMapperService(indexVersion, settings, fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", dimension);
            b.field("index", indexed);
            b.field("doc_values", docValues);
        }));
        final String description = indexVersion + ": dimension=" + dimension + ", index=" + indexed + ", doc_values=" + docValues;
        assertThat(description, mapperService.fieldType("field").indexType(), equalTo(expected));

        final ParsedDocument doc = mapperService.documentMapper().parse(source(null, b -> {
            b.field("field", NetworkAddress.format(randomIp(randomBoolean())));
            b.field("@timestamp", Instant.now());
            b.field("dim", "foo");
        }, TimeSeriesRoutingHashFieldMapper.encode(randomInt())));
        final List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertThat(description, fields.stream().anyMatch(f -> f.fieldType().pointDimensionCount() > 0), equalTo(expected.hasPoints()));
        assertThat(
            description,
            fields.stream().anyMatch(f -> f.fieldType().docValuesType() != DocValuesType.NONE),
            equalTo(expected.hasDocValues())
        );
        assertThat(
            description,
            fields.stream().anyMatch(f -> f.fieldType().docValuesSkipIndexType() == DocValuesSkipIndexType.RANGE),
            equalTo(expected.hasDocValuesSkipper())
        );
    }

    @Override
    protected String generateRandomInputValue(MappedFieldType ft) {
        return NetworkAddress.format(randomIp(randomBoolean()));
    }

    @Override
    protected boolean dedupAfterFetch() {
        return true;
    }

    public void testScriptAndPrecludedParameters() {
        {
            Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
                b.field("type", "ip");
                b.field("script", "test");
                b.field("null_value", 7);
            })));
            assertThat(
                e.getMessage(),
                equalTo("Failed to parse mapping: Field [null_value] cannot be set in conjunction with field [script]")
            );
        }
        {
            Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
                b.field("type", "ip");
                b.field("script", "test");
                b.field("ignore_malformed", "true");
            })));
            assertThat(
                e.getMessage(),
                equalTo("Failed to parse mapping: Field [ignore_malformed] cannot be set in conjunction with field [script]")
            );
        }
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        return new IpSyntheticSourceSupport(ignoreMalformed, false);
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupportColumnar(boolean ignoreMalformed) {
        return new IpSyntheticSourceSupport(ignoreMalformed, true);
    }

    private static class IpSyntheticSourceSupport implements SyntheticSourceSupport {
        private final InetAddress nullValue = usually() ? null : randomIp(randomBoolean());
        private final boolean ignoreMalformed;
        // Decided once per instance so that the generated mapping is stable across the throwaway and per-document examples.
        private final boolean isColumnar;
        private final boolean enforceSingleValue;

        private IpSyntheticSourceSupport(boolean ignoreMalformed, boolean isColumnar) {
            this.ignoreMalformed = ignoreMalformed;
            this.isColumnar = isColumnar;
            this.enforceSingleValue = isColumnar && randomBoolean();
        }

        @Override
        public boolean isColumnar() {
            return isColumnar;
        }

        @Override
        public boolean enforcesSingleValue() {
            return enforceSingleValue;
        }

        @Override
        public SyntheticSourceExample example(int maxValues) {
            // When multi_value is disabled a document may only have a single value, so never take the multi-valued branch below.
            if (enforceSingleValue || randomBoolean()) {
                Tuple<Object, Object> v = generateValue();
                if (v.v2() instanceof InetAddress a) {
                    return new SyntheticSourceExample(v.v1(), NetworkAddress.format(a), this::mapping);
                }
                return new SyntheticSourceExample(v.v1(), v.v2(), this::mapping);
            }
            List<Tuple<Object, Object>> values = randomList(1, maxValues, this::generateValue);
            List<Object> in = values.stream().map(Tuple::v1).toList();
            List<Object> outList;
            if (isColumnar) {
                // columnar mode preserves insertion order and duplicates
                outList = values.stream()
                    .filter(v -> v.v2() instanceof InetAddress)
                    .map(v -> NetworkAddress.format((InetAddress) v.v2()))
                    .collect(Collectors.toCollection(ArrayList::new));
            } else {
                outList = values.stream()
                    .filter(v -> v.v2() instanceof InetAddress)
                    .map(v -> new BytesRef(InetAddressPoint.encode((InetAddress) v.v2())))
                    .collect(Collectors.toSet())
                    .stream()
                    .sorted(BytesRef::compareTo)
                    .map(v -> InetAddressPoint.decode(v.bytes))
                    .map(NetworkAddress::format)
                    .collect(Collectors.toCollection(ArrayList::new));
            }
            // Columnar indices route malformed values to the UNSORTED ._on_failure column (encounter order);
            // non-columnar indices use the SORTED ._ignore_malformed column.
            Stream<Object> malformedStream = values.stream().filter(v -> false == v.v2() instanceof InetAddress).map(Tuple::v2);
            (isColumnar ? malformedStream : malformedStream.sorted(SyntheticSourceMalformedValueSorter.comparator())).forEach(outList::add);
            Object out = outList.size() == 1 ? outList.get(0) : outList;
            return new SyntheticSourceExample(in, out, this::mapping);
        }

        private Tuple<Object, Object> generateValue() {
            if (ignoreMalformed && randomBoolean()) {
                List<Supplier<Object>> choices = List.of(
                    () -> randomAlphaOfLength(3),
                    ESTestCase::randomInt,
                    ESTestCase::randomLong,
                    ESTestCase::randomFloat,
                    ESTestCase::randomDouble
                );
                Object v = randomFrom(choices).get();
                return Tuple.tuple(v, v);
            }
            if (nullValue != null && randomBoolean()) {
                return Tuple.tuple(null, nullValue);
            }
            InetAddress addr = randomIp(randomBoolean());
            return Tuple.tuple(NetworkAddress.format(addr), addr);
        }

        private void mapping(XContentBuilder b) throws IOException {
            b.field("type", "ip");
            if (nullValue != null) {
                b.field("null_value", NetworkAddress.format(nullValue));
            }
            if (rarely()) {
                b.field("index", false);
            }
            if (rarely()) {
                b.field("store", false);
            }
            if (ignoreMalformed) {
                b.field("ignore_malformed", true);
            }
            if (isColumnar && enforceSingleValue) {
                b.field("multi_value", false);
            }
        }

        @Override
        public List<SyntheticSourceInvalidExample> invalidExample() throws IOException {
            return List.of();
        }
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        return new IngestScriptSupport() {
            @Override
            protected IpFieldScript.Factory emptyFieldScript() {
                return (fieldName, params, searchLookup, onScriptError) -> ctx -> new IpFieldScript(
                    fieldName,
                    params,
                    searchLookup,
                    OnScriptError.FAIL,
                    ctx
                ) {
                    @Override
                    public void execute() {}
                };
            }

            @Override
            protected IpFieldScript.Factory nonEmptyFieldScript() {
                return (fieldName, params, searchLookup, onScriptError) -> ctx -> new IpFieldScript(
                    fieldName,
                    params,
                    searchLookup,
                    OnScriptError.FAIL,
                    ctx
                ) {
                    @Override
                    public void execute() {
                        emit("192.168.0.1");
                    }
                };
            }
        };
    }

    @Override
    protected boolean supportsMultiValueParameter() {
        return true;
    }

    @Override
    protected boolean supportsNullabilityParameter() {
        return true;
    }

    @Override
    protected boolean supportsOnFailureParameter() {
        return true;
    }

    @Override
    protected DocValuesType expectedDocValuesTypeForMultiValueFalse() {
        return DocValuesType.BINARY;
    }

    private DocumentMapper columnarDocumentMapper(IndexVersion version, CheckedConsumer<XContentBuilder, IOException> mapping)
        throws IOException {
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        return createMapperService(version, columnarSettings, fieldMapping(mapping)).documentMapper();
    }

    /**
     * Before {@link IndexVersions#COLUMNAR_IP_FIELD}, IP high-cardinality doc values keep the SeparateCount format in strict
     * columnar modes, because readers take the framing from the mapping.
     */
    public void testHighCardinalityDocValuesUsesSeparateCountFormat() throws IOException {
        IndexVersion version = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_IP_FIELD);
        DocumentMapper mapper = columnarDocumentMapper(version, b -> b.field("type", "ip"));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "::1")));

        assertFalse(
            "primary IP high-cardinality doc_values must be written in SeparateCount format (with .counts companion) for the "
                + "index version before COLUMNAR_IP_FIELD",
            doc.rootDoc().getFields("field.counts").isEmpty()
        );
        assertNull(ipMapper(mapper).columnarStringOptions());
    }

    public void testColumnarPayloadFromColumnarIpFieldVersion() throws IOException {
        DocumentMapper mapper = columnarDocumentMapper(IndexVersions.COLUMNAR_IP_FIELD, b -> b.field("type", "ip"));
        IpFieldMapper ipMapper = ipMapper(mapper);
        assertEquals(BinaryDocValuesFormat.COLUMNAR_PAYLOAD, ipMapper.fieldType().binaryFormat());
        assertEquals(StringColumnOptions.DEFAULT, ipMapper.columnarStringOptions());
        assertNull(ipMapper.getOffsetFieldName());
        assertTrue(ipMapper.storesArrayValuesInOrder());

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "::1", "::2", "::1")));

        assertThat(doc.rootDoc().getField("field"), instanceOf(ColumnarBinaryDocValuesField.class));
        assertThat(doc.rootDoc().getFields("field.counts"), empty());
        assertThat(doc.rootDoc().getFields("field.offsets"), empty());
    }

    /** As for a numeric payload, nulls and empty arrays record nothing, so a document holding only those has no field at all. */
    public void testColumnarPayloadKeepsNoNullsOrEmptyArrays() throws IOException {
        for (boolean indexed : new boolean[] { false, true }) {
            DocumentMapper mapper = columnarDocumentMapper(
                IndexVersions.COLUMNAR_IP_FIELD,
                b -> b.field("type", "ip").field("index", indexed)
            );

            ParsedDocument mixed = mapper.parse(
                source(b -> b.startArray("field").nullValue().value("::1").nullValue().value("::2").endArray())
            );
            List<IndexableField> payloads = mixed.rootDoc()
                .getFields("field")
                .stream()
                .filter(f -> f instanceof ColumnarBinaryDocValuesField)
                .toList();
            assertThat(payloads, hasSize(1));
            assertThat(
                payloads.get(0).binaryValue(),
                equalTo(
                    payload(
                        new BytesRef(InetAddressPoint.encode(forString("::1"))),
                        new BytesRef(InetAddressPoint.encode(forString("::2")))
                    )
                )
            );

            for (CheckedConsumer<XContentBuilder, IOException> allNull : List.<CheckedConsumer<XContentBuilder, IOException>>of(
                b -> b.startArray("field").nullValue().nullValue().endArray(),
                b -> b.startArray("field").nullValue().endArray(),
                b -> b.nullField("field")
            )) {
                assertThat("indexed=" + indexed, mapper.parse(source(allNull)).rootDoc().getFields("field"), empty());
            }

            LuceneDocument empty = new LuceneDocument();
            ipMapper(mapper).recordEmptyArrayInOrder(empty);
            assertThat("indexed=" + indexed, empty.getFields("field"), empty());
        }
    }

    public void testColumnarPlainWhenMultiValueFalse() throws IOException {
        DocumentMapper mapper = columnarDocumentMapper(
            IndexVersions.COLUMNAR_IP_FIELD,
            b -> b.field("type", "ip").field("multi_value", false)
        );
        IpFieldMapper ipMapper = ipMapper(mapper);
        assertEquals(BinaryDocValuesFormat.PLAIN, ipMapper.fieldType().binaryFormat());
        assertEquals(StringColumnOptions.DEFAULT.withSingleValued(true), ipMapper.columnarStringOptions());

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "::1")));

        IndexableField field = doc.rootDoc().getField("field");
        assertThat(field, not(instanceOf(ColumnarBinaryDocValuesField.class)));
        assertEquals(DocValuesType.BINARY, field.fieldType().docValuesType());
        assertEquals(new BytesRef(InetAddressPoint.encode(forString("::1"))), field.binaryValue());
        assertThat(doc.rootDoc().getFields("field.counts"), empty());
    }

    public void testColumnarPayloadWithPoints() throws IOException {
        DocumentMapper mapper = columnarDocumentMapper(IndexVersions.COLUMNAR_IP_FIELD, b -> b.field("type", "ip").field("index", true));
        IpFieldMapper ipMapper = ipMapper(mapper);
        assertEquals(BinaryDocValuesFormat.COLUMNAR_PAYLOAD, ipMapper.fieldType().binaryFormat());
        assertEquals(StringColumnOptions.DEFAULT, ipMapper.columnarStringOptions());
        assertNull(ipMapper.getOffsetFieldName());

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "::2", "::1", "::2")));

        assertThat(doc.rootDoc().getFields("field").stream().filter(f -> f.fieldType().pointDimensionCount() > 0).count(), equalTo(3L));
        List<IndexableField> payloads = doc.rootDoc()
            .getFields("field")
            .stream()
            .filter(f -> f instanceof ColumnarBinaryDocValuesField)
            .toList();
        assertThat(payloads, hasSize(1));
        assertThat(
            payloads.get(0).binaryValue(),
            equalTo(
                payload(
                    new BytesRef(InetAddressPoint.encode(forString("::2"))),
                    new BytesRef(InetAddressPoint.encode(forString("::1"))),
                    new BytesRef(InetAddressPoint.encode(forString("::2")))
                )
            )
        );
        assertThat(doc.rootDoc().getFields("field.counts"), empty());
        assertThat(doc.rootDoc().getFields("field.offsets"), empty());
    }

    public void testColumnarPlainWithPoints() throws IOException {
        DocumentMapper mapper = columnarDocumentMapper(
            IndexVersions.COLUMNAR_IP_FIELD,
            b -> b.field("type", "ip").field("index", true).field("multi_value", false)
        );
        IpFieldMapper ipMapper = ipMapper(mapper);
        assertEquals(BinaryDocValuesFormat.PLAIN, ipMapper.fieldType().binaryFormat());
        assertEquals(StringColumnOptions.DEFAULT.withSingleValued(true), ipMapper.columnarStringOptions());
    }

    public void testNotColumnarOutsideStrictColumnarModes() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.getName()).build();
        DocumentMapper mapper = createMapperService(IndexVersions.COLUMNAR_IP_FIELD, settings, fieldMapping(b -> b.field("type", "ip")))
            .documentMapper();
        assertNull(ipMapper(mapper).columnarStringOptions());
    }

    private static IpFieldMapper ipMapper(DocumentMapper mapper) {
        return (IpFieldMapper) mapper.mappers().getMapper("field");
    }

    private static InetAddress forString(String ip) {
        return InetAddresses.forString(ip);
    }

    private static BytesRef payload(BytesRef... slots) {
        StringBinaryPayload.Builder builder = new StringBinaryPayload.Builder();
        return builder.encode(Arrays.asList(slots));
    }

    /**
     * IP high-cardinality doc values are written via a MultiValuedBinaryDocValuesField. The feature was introduced after the
     * SeparateCount format became the norm, so there is no legacy IntegratedCount data. The primary write path must produce
     * SeparateCount output regardless of indexCreatedVersion so the read path can decode it.
     */
    public void testHighCardinalityDocValuesUsesSeparateCountFormatForPreviousIndexVersion() throws IOException {
        IndexVersion legacyVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES);
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(legacyVersion, columnarSettings, fieldMapping(b -> b.field("type", "ip")))
            .documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "::1")));

        assertFalse(
            "primary IP high-cardinality doc_values must be written in SeparateCount format (with .counts companion) even for "
                + "legacy index versions",
            doc.rootDoc().getFields("field.counts").isEmpty()
        );
    }

    /**
     * Single malformed value routes to the {@code _ignored} fallback. Only one {@link FieldMapper#parse(DocumentParserContext)} call
     * fires, so enforcement does not trip.
     */
    public void testMultiValueFalseAcceptsSingleIgnoreMalformedValue() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> {
            b.field("type", "ip").field("ignore_malformed", true);
            b.field("multi_value", false);
        }));
        mapper.parse(source(b -> b.field("field", "not-an-ip")));
    }

    /**
     * Both values are malformed and would route to the {@code _ignored} fallback. Enforcement still throws on the second
     * {@link FieldMapper#parse(DocumentParserContext)} call before either is handled.
     */
    public void testMultiValueFalseRejectsTwoIgnoreMalformedFallbacks() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> {
            b.field("type", "ip").field("ignore_malformed", true);
            b.field("multi_value", false);
        }));
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", "not-an-ip", "also-not-an-ip")))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    public void testMultiValueFalseRejectsNormalPlusIgnoreMalformedFallback() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> {
            b.field("type", "ip").field("ignore_malformed", true);
            b.field("multi_value", false);
        }));
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", "::1", "not-an-ip")))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * Mirror of {@link #testMultiValueFalseRejectsNormalPlusIgnoreMalformedFallback} with the order reversed: first value is
     * malformed and would route to the {@code _ignored} fallback, second is a valid IP. Enforcement still fires on the second parse
     * call.
     */
    public void testMultiValueFalseRejectsIgnoreMalformedFallbackPlusNormal() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> {
            b.field("type", "ip").field("ignore_malformed", true);
            b.field("multi_value", false);
        }));
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", "not-an-ip", "::1")))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    public void testHighCardinalityAllowedForIndexSortField() throws IOException {
        // LOGSDB_COLUMNAR (strict columnar) defaults doc values to high cardinality; cardinality is not user-configurable.
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB_COLUMNAR.name())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "field")
            .build();
        // cardinality: high is now valid for index sort fields.
        MapperService ms = createMapperService(settings, mapping(b -> {
            b.startObject("field");
            b.field("type", "ip");
            b.endObject();
        }));
        var ft = (IpFieldMapper.IpFieldType) ms.fieldType("field");
        assertNotNull(ft);
        assertTrue(ft.usesBinaryDocValues());
    }

    public void testColumnarArrayOrderRoundTrip() throws IOException {
        // A newer index drops the null.
        assertColumnarArrayOrderRoundTrip(IndexVersion.current(), false);
    }

    public void testLegacyColumnarArrayOrderRoundTrip() throws IOException {
        // An index created before the version keeps the null in its place.
        assertColumnarArrayOrderRoundTrip(IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS), true);
    }

    private void assertColumnarArrayOrderRoundTrip(IndexVersion version, boolean keepsNull) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(version, settings, mapping(b -> b.startObject("field").field("type", "ip").endObject()))
            .documentMapper();

        // Arrival order differs from the binary-sorted order (10.0.0.1 < 172.16.5.4 < 192.168.1.10); the duplicate must survive.
        String result = syntheticSource(mapper, b -> {
            b.startArray("field");
            b.value("192.168.1.10");
            b.value("10.0.0.1");
            b.nullValue();
            b.value("172.16.5.4");
            b.value("192.168.1.10");
            b.endArray();
        });
        String nullElement = keepsNull ? "null," : "";
        assertThat(result, containsString("\"field\":[\"192.168.1.10\",\"10.0.0.1\"," + nullElement + "\"172.16.5.4\",\"192.168.1.10\"]"));
    }

    @Override
    protected String randomSyntheticSourceKeep() {
        return "all";
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        return List.of(
            // TODO - shortcuts are disabled here, can we enable them?
            new SortShortcutSupport(this::minimalMapping, this::writeField, false),
            new SortShortcutSupport(IndexVersion.fromId(5000099), this::minimalMapping, this::writeField, false)
        );
    }

    @Override
    protected Object[] getThreeSampleValues() {
        return new Object[] { "192.168.0.1", "192.168.0.2", "192.168.0.3" };
    }

    /** Runs the check of {@code MapperTestCase#testMultiValueFalseOnFailureIgnoreBlockLoaderSeesOneValue}, which this class skips. */
    public void testOnFailureIgnoreDivertedValueIsNotLoaded() throws IOException {
        assertDivertedValueIsNotLoaded(getSampleValueForDocument());
    }

    public void testScriptedFieldIsNotStaticallySingleValued() throws IOException {
        assertScriptedFieldIsNotStaticallySingleValued("non-empty");
    }

    public void testBloomFilterParameterIsReadAndSerialized() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final Settings columnar = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        for (Boolean value : new Boolean[] { null, true, false }) {
            final MapperService mapperService = createMapperService(columnar, fieldMapping(b -> {
                b.field("type", "ip");
                if (value != null) {
                    b.field("bloom_filter", value);
                }
            }));
            final FieldMapper mapper = (FieldMapper) mapperService.documentMapper().mappers().getMapper("field");
            assertEquals(value, mapper.columnarBloomFilter());
            final String source = mapperService.documentMapper().mappingSource().string();
            assertEquals(source, value != null, source.contains("bloom_filter"));
            if (value != null) {
                assertThat(source, containsString("\"bloom_filter\":" + value));
            }
        }
    }

    public void testBloomFilterParameterIsRejectedOutsideColumnarMode() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        for (IndexMode mode : new IndexMode[] { IndexMode.STANDARD, IndexMode.LOGSDB }) {
            final Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build();
            for (boolean value : new boolean[] { true, false }) {
                final Exception e = expectThrows(
                    MapperParsingException.class,
                    () -> createMapperService(settings, fieldMapping(b -> b.field("type", "ip").field("bloom_filter", value)))
                );
                assertThat(e.getMessage(), containsString("Parameter [bloom_filter] is only supported in a columnar index mode"));
            }
        }
    }

    public void testBloomFilterParameterIsRejectedBeforeTheFiltersExisted() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final Settings columnar = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        final IndexVersion older = IndexVersionUtils.randomVersionBetween(
            IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_MEMBERSHIP_FILTER)
        );
        final Exception e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(older, columnar, fieldMapping(b -> b.field("type", "ip").field("bloom_filter", true)))
        );
        assertThat(e.getMessage(), containsString("Parameter [bloom_filter] needs an index created on or after"));
    }

    public void testBloomFilterParameterIsRejectedOnThePrimarySortField() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final Settings sorted = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .putList(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "field")
            .build();
        final Exception e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(sorted, fieldMapping(b -> b.field("type", "ip").field("bloom_filter", false)))
        );
        assertThat(e.getMessage(), containsString("Parameter [bloom_filter] is not supported on [field], the primary index sort field"));
        // Without the parameter the same field maps.
        createMapperService(sorted, fieldMapping(b -> b.field("type", "ip")));
    }

    public void testBloomFilterParameterMustBeABoolean() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final Settings columnar = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        expectThrows(
            MapperParsingException.class,
            () -> createMapperService(columnar, fieldMapping(b -> b.field("type", "ip").field("bloom_filter", "maybe")))
        );
    }

    public void testBloomFilterParameterCannotBeUpdated() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final Settings columnar = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        final MapperService mapperService = createMapperService(
            columnar,
            fieldMapping(b -> b.field("type", "ip").field("bloom_filter", true))
        );
        // Restating the value is fine.
        merge(mapperService, fieldMapping(b -> b.field("type", "ip").field("bloom_filter", true)));
        final Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, fieldMapping(b -> b.field("type", "ip").field("bloom_filter", false)))
        );
        assertThat(e.getMessage(), containsString("Cannot update parameter [bloom_filter] from [true] to [false]"));
    }
}
