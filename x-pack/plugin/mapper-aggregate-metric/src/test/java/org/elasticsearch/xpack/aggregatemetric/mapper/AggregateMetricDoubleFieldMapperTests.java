/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.aggregatemetric.mapper;

import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperTestCase;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.aggregatemetric.AggregateMetricMapperPlugin;
import org.elasticsearch.xpack.aggregatemetric.mapper.AggregateMetricDoubleFieldMapper.Metric;
import org.elasticsearch.xpack.core.aggregatemetric.AggregateMetricDoubleEscfSchema;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.AssumptionViolatedException;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.aggregatemetric.mapper.AggregateMetricDoubleFieldMapper.Names.IGNORE_MALFORMED;
import static org.elasticsearch.xpack.aggregatemetric.mapper.AggregateMetricDoubleFieldMapper.Names.METRICS;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.core.IsInstanceOf.instanceOf;

public class AggregateMetricDoubleFieldMapperTests extends MapperTestCase {

    public static final String METRICS_FIELD = METRICS;
    public static final String CONTENT_TYPE = AggregateMetricDoubleFieldMapper.CONTENT_TYPE;
    public static final String DEFAULT_METRIC = AggregateMetricDoubleFieldMapper.Names.DEFAULT_METRIC;

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new AggregateMetricMapperPlugin());
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", CONTENT_TYPE).field(METRICS_FIELD, new String[] { "sum", "value_count" });
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck(DEFAULT_METRIC, fieldMapping(this::minimalMapping), fieldMapping(b -> {
            b.field("type", CONTENT_TYPE).field(METRICS_FIELD, new String[] { "min", "max" }).field(DEFAULT_METRIC, "min");
        }));

        checker.registerConflictCheck(METRICS_FIELD, fieldMapping(this::minimalMapping), fieldMapping(b -> {
            b.field("type", CONTENT_TYPE).field(METRICS_FIELD, new String[] { "min", "max" });
        }));

        checker.registerConflictCheck("time_series_metric", b -> b.field("time_series_metric", "gauge"));

        checker.registerConflictCheck(METRICS_FIELD, fieldMapping(this::minimalMapping), fieldMapping(b -> {
            b.field("type", CONTENT_TYPE).field(METRICS_FIELD, new String[] { "min", "max", "value_count", "sum" });
        }));
    }

    @Override
    protected Object getSampleValueForDocument() {
        return Map.of("value_count", 14, "sum", 100.0);
    }

    @Override
    protected Object getSampleObjectForDocument() {
        return getSampleValueForDocument();
    }

    @Override
    protected Object getSampleValueForQuery() {
        return 50.0;
    }

    @Override
    protected boolean supportsStoredFields() {
        return false;
    }

    @Override
    protected String[] getParseMaximalWarnings() {
        return new String[] { "Parameter [default_metric] is deprecated and will be removed in a future version" };
    }

    /**
     * Test parsing field mapping and adding simple field
     */
    public void testParseValue() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("field").field("value_count", 14).field("sum", 100.0).endObject()));

        IndexableField f = doc.rootDoc().getField("field.sum");
        assertThat(f, instanceOf(SortedNumericDocValuesField.class));
        SortedNumericDocValuesField sdv = (SortedNumericDocValuesField) f;
        assertEquals(NumericUtils.doubleToSortableLong(100.0), sdv.numericValue());
        assertThat(sdv.fieldType().docValuesSkipIndexType(), equalTo(DocValuesSkipIndexType.NONE));

        Mapper fieldMapper = mapper.mappers().getMapper("field");
        assertThat(fieldMapper, instanceOf(AggregateMetricDoubleFieldMapper.class));
    }

    /** {@link AggregateMetricDoubleEscfSchema} writes values without this mapper, so it must name exactly the metrics it parses. */
    public void testEscfSchemaFieldNames() {
        assertThat(
            Set.of(
                AggregateMetricDoubleEscfSchema.MIN_FIELD,
                AggregateMetricDoubleEscfSchema.MAX_FIELD,
                AggregateMetricDoubleEscfSchema.SUM_FIELD,
                AggregateMetricDoubleEscfSchema.VALUE_COUNT_FIELD
            ),
            equalTo(EnumSet.allOf(Metric.class).stream().map(Metric::name).collect(Collectors.toSet()))
        );
    }

    /** What {@link AggregateMetricDoubleEscfSchema} writes are the metrics of this mapper, wherever they were written to. */
    public void testParseWhatTheEscfSchemaWrites() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> b.field("type", CONTENT_TYPE).field(METRICS_FIELD, new String[] { "min", "max", "sum", "value_count" }))
        );
        for (SourceToParse source : sourcesOfWrittenObject("field", sink -> {
            AggregateMetricDoubleEscfSchema.writeMin(sink, 1.5);
            AggregateMetricDoubleEscfSchema.writeMax(sink, 4.5);
            AggregateMetricDoubleEscfSchema.writeSum(sink, 12.0);
            AggregateMetricDoubleEscfSchema.writeValueCount(sink, 4);
        })) {
            ParsedDocument doc = mapper.parse(source);
            assertThat(doc.rootDoc().getField("field.min").numericValue(), equalTo(NumericUtils.doubleToSortableLong(1.5)));
            assertThat(doc.rootDoc().getField("field.max").numericValue(), equalTo(NumericUtils.doubleToSortableLong(4.5)));
            assertThat(doc.rootDoc().getField("field.sum").numericValue(), equalTo(NumericUtils.doubleToSortableLong(12.0)));
            assertThat(doc.rootDoc().getField("field.value_count").numericValue(), equalTo(4L));
        }
    }

    /**
     * Test that invalid field mapping containing no metrics is not accepted
     */
    public void testInvalidMapping() throws Exception {
        XContentBuilder mapping = XContentFactory.jsonBuilder()
            .startObject()
            .startObject("_doc")
            .startObject("properties")
            .startObject("metric")
            .field("type", CONTENT_TYPE)
            .endObject()
            .endObject()
            .endObject()
            .endObject();

        Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(mapping));
        assertThat(e.getMessage(), containsString("Property [metrics] is required for field [metric]."));
    }

    /**
     * Test parsing an aggregate_metric field that contains no values
     */
    public void testParseEmptyValue() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        Exception e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.startObject("field").endObject())));
        assertThat(e.getCause().getMessage(), containsString("Aggregate metric field [field] must contain all metrics [sum, value_count]"));
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return true;
    }

    @Override
    protected List<ExampleMalformedValue> exampleMalformedValues() {
        var sum = randomDoubleBetween(-100, 100, false);
        var valueCount = randomIntBetween(1, Integer.MAX_VALUE);

        var randomString = randomAlphaOfLengthBetween(1, 10);
        var randomLong = randomLong();
        var randomDouble = randomDouble();
        var randomBoolean = randomBoolean();

        return List.of(
            // wrong input structure
            exampleMalformedValue(b -> b.value(randomString)).errorMatches("Failed to parse object"),
            exampleMalformedValue(b -> b.value(randomLong)).errorMatches("Failed to parse object"),
            exampleMalformedValue(b -> b.value(randomDouble)).errorMatches("Failed to parse object"),
            exampleMalformedValue(b -> b.value(randomBoolean)).errorMatches("Failed to parse object"),
            // no metrics
            exampleMalformedValue(b -> b.startObject().endObject()).errorMatches(
                "Aggregate metric field [field] must contain all metrics [sum, value_count]"
            ),
            // unmapped metric
            exampleMalformedValue(
                b -> b.startObject().field("min", randomLong).field("value_count", valueCount).field("sum", sum).endObject()
            ).errorMatches("Aggregate metric [min] does not exist in the mapping of field [field]"),
            // missing metric
            exampleMalformedValue(b -> b.startObject().field("sum", sum).endObject()).errorMatches(
                "Aggregate metric field [field] must contain all metrics [sum, value_count]"
            ),
            // invalid metric value
            exampleMalformedValue(b -> b.startObject().field("sum", "100.0").field("value_count", valueCount).endObject()).errorMatches(
                "Failed to parse object: expecting token of type [VALUE_NUMBER] but found [VALUE_STRING]"
            ),
            // Invalid metric value with additional data.
            // `min` field triggers the error and all additional data should be preserved in synthetic source.
            exampleMalformedValue(
                b -> b.startObject()
                    .field("value_count", valueCount)
                    .field("sum", "100.0")
                    .field("hello", randomString)
                    .startObject("object")
                    .field("hello", randomLong)
                    .endObject()
                    .array("list", randomString, randomString)
                    .endObject()
            ).errorMatches("Failed to parse object: expecting token of type [VALUE_NUMBER] but found [VALUE_STRING]"),
            // metric is an object
            exampleMalformedValue(
                b -> b.startObject().startObject("sum").field("hello", "world").endObject().field("value_count", valueCount).endObject()
            ).errorMatches("Failed to parse object: expecting token of type [VALUE_NUMBER] but found [START_OBJECT]"),
            // metric is an array
            exampleMalformedValue(b -> b.startObject().array("sum", "hello", "world").field("value_count", valueCount).endObject())
                .errorMatches("Failed to parse object: expecting token of type [VALUE_NUMBER] but found [START_ARRAY]"),
            // negative value count
            exampleMalformedValue(b -> b.startObject().field("sum", sum).field("value_count", -1 * valueCount).endObject()).errorMatches(
                "Aggregate metric [value_count] of field [field] cannot be a negative number"
            ),
            // value count with decimal digits (whole numbers formatted as doubles are permitted, but non-whole numbers are not)
            exampleMalformedValue(b -> b.startObject().field("sum", sum).field("value_count", 77.33).endObject()).errorMatches(
                "failed to parse [value_count] sub field: 77.33 cannot be converted to Integer without data loss"
            )
        );
    }

    /**
     * Test adding a metric that other than the supported ones (min, max, sum, value_count)
     */
    public void testUnsupportedMetric() throws Exception {
        Exception e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(
                fieldMapping(b -> b.field("type", CONTENT_TYPE).field(METRICS_FIELD, new String[] { "min", "max", "unsupported" }))
            )
        );
        assertThat(e.getMessage(), containsString("Metric [unsupported] is not supported."));
    }

    /**
     * Test parsing a value_count metric written as double with zero decimal digits
     */
    public void testValueCountDouble() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("field").field("sum", 1250.0).field("value_count", 77.0).endObject()));
        assertEquals(77, doc.rootDoc().getField("field.value_count").numericValue().longValue());
    }

    /**
     * Test parsing a metric and check the min max value
     */
    public void testCheckMinMaxValue() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> b.field("type", CONTENT_TYPE).field(METRICS_FIELD, new String[] { "min", "max" }))
        );

        // min > max
        Exception e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startObject("field").field("min", 50.0).field("max", 10.0).endObject()))
        );
        assertThat(e.getCause().getMessage(), containsString("Aggregate metric field [field] max value cannot be smaller than min value"));

        // min == max
        mapper.parse(source(b -> b.startObject("field").field("min", 50.0).field("max", 50.0).endObject()));

        // min < max
        mapper.parse(source(b -> b.startObject("field").field("min", 10.0).field("max", 50.0).endObject()));
    }

    private void randomSingleMetricMapping(XContentBuilder b, int randomNumber) throws IOException {
        b.field("type", CONTENT_TYPE);
        switch (randomNumber) {
            case 0 -> b.field(METRICS_FIELD, new String[] { "min" });
            case 1 -> b.field(METRICS_FIELD, new String[] { "max" });
            case 2 -> b.field(METRICS_FIELD, new String[] { "value_count" });
            case 3 -> b.field(METRICS_FIELD, new String[] { "sum" });
        }
    }

    /**
     * Test inserting a document containing an array of metrics. An exception must be thrown.
     */
    public void testParseArrayValue() throws Exception {
        int randomNumber = randomIntBetween(0, 3);
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> randomSingleMetricMapping(b, randomNumber)));
        Exception e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
            b.startArray("field").startObject();
            switch (randomNumber) {
                case 0 -> b.field("min", 10.0);
                case 1 -> b.field("max", 50);
                case 2 -> b.field("value_count", 3);
                case 3 -> b.field("sum", 100.0);
            }
            b.endObject();
            b.startObject();
            switch (randomNumber) {
                case 0 -> b.field("min", 20.0);
                case 1 -> b.field("max", 60);
                case 2 -> b.field("value_count", 2);
                case 3 -> b.field("sum", 200.0);
            }

            b.endObject().endArray();
        })));
        assertThat(
            e.getCause().getMessage(),
            containsString(
                "Field [field] of type [aggregate_metric_double] "
                    + "does not support indexing multiple values for the same field in the same document"
            )
        );
    }

    /**
     * Test setting the default_metric explicitly
     */
    public void testExplicitDefaultMetric() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(
                b -> b.field("type", CONTENT_TYPE).field(METRICS_FIELD, new String[] { "value_count", "sum" }).field(DEFAULT_METRIC, "sum")
            )
        );
        assertParseMaximalWarnings();
    }

    /**
     * Test parsing field mapping and adding simple field
     */
    public void testParseNestedValue() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(
                b -> b.startObject("properties")
                    .startObject("subfield")
                    .field("type", CONTENT_TYPE)
                    .field(METRICS_FIELD, new String[] { "min", "max", "sum", "value_count" })
                    .endObject()
                    .endObject()
            )
        );

        Mapper fieldMapper = mapper.mappers().getMapper("field.subfield");
        assertThat(fieldMapper, instanceOf(AggregateMetricDoubleFieldMapper.class));
        ParsedDocument doc = mapper.parse(
            source(
                b -> b.startObject("field")
                    .startObject("subfield")
                    .field("min", 10.1)
                    .field("max", 50.0)
                    .field("sum", 43)
                    .field("value_count", 14)
                    .endObject()
                    .endObject()
            )
        );
        assertThat(doc.rootDoc().getField("field.subfield.min"), notNullValue());
    }

    /**
     *  subfields of aggregate_metric_double should not be searchable or exposed in field_caps
     */
    public void testNoSubFieldsIterated() throws IOException {
        Metric[] values = Metric.values();
        List<Metric> subset = randomSubsetOf(randomIntBetween(1, values.length), values);
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", CONTENT_TYPE).field(METRICS_FIELD, subset)));
        Iterator<Mapper> iterator = mapper.mappers().getMapper("field").iterator();
        assertFalse(iterator.hasNext());
    }

    public void testFieldCaps() throws IOException {
        MapperService aggMetricMapperService = createMapperService(fieldMapping(this::minimalMapping));
        MappedFieldType fieldType = aggMetricMapperService.fieldType("field");
        assertThat(fieldType.familyTypeName(), equalTo("aggregate_metric_double"));
        assertTrue(fieldType.isSearchable());
        assertTrue(fieldType.isAggregatable());
    }

    /*
     * Since all queries for aggregate_metric_double fields are delegated to their default_metric numeric
     *  sub-field, we override this method so that testExistsQueryMinimalMapping() passes successfully.
     */
    protected void assertExistsQuery(MappedFieldType fieldType, Query query, LuceneDocument fields) {
        assertThat(query, Matchers.instanceOf(FieldExistsQuery.class));
        FieldExistsQuery fieldExistsQuery = (FieldExistsQuery) query;
        assertThat(
            fieldExistsQuery.getField(),
            anyOf(equalTo("field.min"), equalTo("field.max"), equalTo("field.sum"), equalTo("field.value_count"))
        );
        assertNoFieldNamesField(fields);
    }

    @Override
    protected Object generateRandomInputValue(MappedFieldType ft) {
        assumeFalse("Test implemented in a follow up", true);
        return null;
    }

    public void testCannotBeUsedInMultifields() {
        Exception e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("metric");
            minimalMapping(b);
            b.endObject();
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("Field [metric] of type [aggregate_metric_double] can't be used in multifields"));
    }

    public void testMetricType() throws IOException {
        // Test default setting
        MapperService mapperService = createMapperService(fieldMapping(b -> minimalMapping(b)));
        AggregateMetricDoubleFieldMapper.AggregateMetricDoubleFieldType ft =
            (AggregateMetricDoubleFieldMapper.AggregateMetricDoubleFieldType) mapperService.fieldType("field");
        assertNull(ft.getMetricType());
        assertMetricType("gauge", AggregateMetricDoubleFieldMapper.AggregateMetricDoubleFieldType::getMetricType);

        {
            // Test invalid metric type for this field type
            Exception e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
                minimalMapping(b);
                b.field("time_series_metric", "counter");
            })));
            assertThat(
                e.getCause().getMessage(),
                containsString("Unknown value [counter] for field [time_series_metric] - accepted values are [gauge]")
            );
        }
        {
            // Test invalid metric type for this field type
            Exception e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
                minimalMapping(b);
                b.field("time_series_metric", "unknown");
            })));
            assertThat(
                e.getCause().getMessage(),
                containsString("Unknown value [unknown] for field [time_series_metric] - accepted values are [gauge]")
            );
        }
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        return new AggregateMetricDoubleSyntheticSourceSupport(ignoreMalformed);
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        throw new AssumptionViolatedException("not supported");
    }

    public void testArrayValueSyntheticSource() throws Exception {
        DocumentMapper mapper = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", CONTENT_TYPE).array("metrics", "min", "max").field("ignore_malformed", "true"))
        ).documentMapper();

        var randomString = randomAlphaOfLength(10);
        CheckedConsumer<XContentBuilder, IOException> arrayValue = b -> {
            b.startArray("field");
            {
                b.startObject().field("max", 100).field("min", 10).endObject();
                b.startObject().field("max", 200).field("min", 20).endObject();
                b.value(randomString);
            }
            b.endArray();
        };

        var expected = JsonXContent.contentBuilder().startObject();
        // First value comes from synthetic field loader and so is formatted in a specific format (e.g. min always come first).
        // Other values are stored as is as part of ignore_malformed logic for synthetic source.
        {
            expected.startArray("field");
            expected.startObject().field("min", 10.0).field("max", 100.0).endObject();
            expected.value(randomString);
            expected.startObject().field("max", 200).field("min", 20).endObject();
            expected.endArray();
        }
        expected.endObject();

        var syntheticSource = syntheticSource(mapper, arrayValue);
        assertEquals(Strings.toString(expected), syntheticSource);
    }

    protected final class AggregateMetricDoubleSyntheticSourceSupport implements SyntheticSourceSupport {
        private final boolean malformedExample;
        private final EnumSet<Metric> storedMetrics;

        public AggregateMetricDoubleSyntheticSourceSupport(boolean malformedExample) {
            this.malformedExample = malformedExample;
            this.storedMetrics = EnumSet.copyOf(randomNonEmptySubsetOf(Arrays.asList(Metric.values())));
        }

        @Override
        public SyntheticSourceExample example(int maxVals) {
            // aggregate_metric_double field does not support arrays
            Object value = randomAggregateMetric();
            return new SyntheticSourceExample(value, value, this::mapping);
        }

        private Map<String, Object> randomAggregateMetric() {
            Map<String, Object> value = new LinkedHashMap<>(storedMetrics.size());
            for (Metric m : storedMetrics) {
                if (Metric.value_count == m) {
                    value.put(m.name(), randomLongBetween(1, 1_000_000));
                } else if (Metric.max == m) {
                    value.put(m.name(), randomDoubleBetween(100d, 1_000_000d, false));
                } else if (Metric.min == m) {
                    value.put(m.name(), randomDoubleBetween(-1_000_000d, 99d, false));
                } else {
                    value.put(m.name(), randomDouble());
                }
            }
            return value;
        }

        private void mapping(XContentBuilder b) throws IOException {
            String[] metrics = storedMetrics.stream().map(Metric::toString).toArray(String[]::new);
            b.field("type", CONTENT_TYPE).array(METRICS_FIELD, metrics);
            if (malformedExample) {
                b.field(IGNORE_MALFORMED, true);
            }
        }

        @Override
        public List<SyntheticSourceInvalidExample> invalidExample() throws IOException {
            return List.of();
        }
    }

    @Override
    public void testSyntheticSourceKeepArrays() {
        // The mapper expects to parse an array of values by default, it's not compatible with array of arrays.
    }

    @Override
    protected boolean supportsCopyTo() {
        return false;
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        Settings settings = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();
        return List.of(
            new SortShortcutSupport(
                IndexVersion.current(),
                settings,
                "field",
                this::minimalMapping,
                b -> {},
                this::writeField,
                Assert::assertNull
            )
        );
    }

    @Override
    protected boolean supportsDocValuesSkippers() {
        return false;   // can't configure `index` so normal test doesn't work
    }

    public void testIndexTypes() throws Exception {
        {
            var indexSettings = getIndexSettingsBuilder().put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
                .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dimension_field")
                .build();
            MapperService mapperService = createMapperService(indexSettings, fieldMapping(this::minimalMapping));
            MappedFieldType ft = mapperService.fieldType("field");
            assertIndexType(ft, IndexType.docValuesOnly(), IndexType.skippers());
        }
        {
            var indexSettings = getIndexSettingsBuilder().put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
                .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dimension_field")
                .build();
            MapperService mapperService = createMapperService(
                indexSettings,
                fieldMapping(b -> randomSingleMetricMapping(b, randomIntBetween(0, 3)))
            );
            MappedFieldType ft = mapperService.fieldType("field");
            assertIndexType(ft, IndexType.skippers(), IndexType.skippers());
        }
        {
            var oldVersion = IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.AGG_METRIC_DOUBLE_REMOVE_POINTS);
            MapperService mapperService = createMapperService(oldVersion, fieldMapping(this::minimalMapping));
            MappedFieldType ft = mapperService.fieldType("field");
            assertIndexType(ft, IndexType.docValuesOnly(), IndexType.points(true, true));
        }
        {
            MapperService mapperService = createMapperService(
                IndexVersions.AGG_METRIC_DOUBLE_REMOVE_POINTS,
                fieldMapping(this::minimalMapping)
            );
            MappedFieldType ft = mapperService.fieldType("field");
            assertIndexType(ft, IndexType.docValuesOnly(), IndexType.docValuesOnly());
        }
    }

    private void assertIndexType(MappedFieldType ft, IndexType indexType, IndexType metricIndexType) {
        assertThat(ft, instanceOf(AggregateMetricDoubleFieldMapper.AggregateMetricDoubleFieldType.class));
        AggregateMetricDoubleFieldMapper.AggregateMetricDoubleFieldType aft =
            (AggregateMetricDoubleFieldMapper.AggregateMetricDoubleFieldType) ft;
        assertThat(aft.indexType(), equalTo(indexType));
        for (MappedFieldType subField : aft.getMetricFields().values()) {
            assertThat(subField.indexType(), equalTo(metricIndexType));
        }
    }

    @Override
    protected boolean supportsDynamicallyAddedMultiFields() {
        // an aggregate_metric_double can not be created without its metrics, so it can not stand in for an existing field in an update
        return false;
    }
}
