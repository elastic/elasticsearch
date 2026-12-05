/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.codec.tsdb.es819.ES819Version3TSDBDocValuesFormat;
import org.elasticsearch.index.mapper.DateFieldMapper.DateFieldType;
import org.elasticsearch.index.mapper.blockloader.docvalues.AbstractNumericBlockLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.script.DateFieldScript;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.junit.Assert;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Comparator;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.index.mapper.DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DateFieldMapperTests extends MapperTestCase {

    @Override
    protected Object getSampleValueForDocument() {
        return "2016-03-11";
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", "date");
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck("doc_values", b -> b.field("doc_values", false));
        checker.registerIgnoredParameter("multi_value");
        checker.registerIgnoredParameter("nullability");
        checker.registerIgnoredParameter("on_failure");
        checker.registerConflictCheck("index", b -> b.field("index", false));
        checker.registerConflictCheck("store", b -> b.field("store", true));
        checker.registerConflictCheck("format", b -> b.field("format", "yyyy-MM-dd"));
        checker.registerConflictCheck("locale", b -> b.field("locale", "es"));
        checker.registerConflictCheck("null_value", b -> b.field("null_value", "34500000"));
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
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "2016-03-11")));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        IndexableField field = fields.get(0);
        assertEquals(1, field.fieldType().pointIndexDimensionCount());
        assertEquals(8, field.fieldType().pointNumBytes());
        assertFalse(field.fieldType().stored());
        assertEquals("LongField <field:1457654400000>", field.toString());
        assertEquals(DocValuesType.SORTED_NUMERIC, field.fieldType().docValuesType());
        assertFalse(field.fieldType().stored());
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
        return DocValuesType.SORTED_NUMERIC;
    }

    public void testNoDocValues() throws Exception {

        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "date").field("doc_values", false)));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "2016-03-11")));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        IndexableField pointField = fields.get(0);
        assertEquals(1, pointField.fieldType().pointIndexDimensionCount());
    }

    public void testStore() throws Exception {

        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "date").field("store", true)));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "2016-03-11")));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        IndexableField field = fields.get(0);
        assertEquals(1, field.fieldType().pointIndexDimensionCount());
        assertEquals(DocValuesType.SORTED_NUMERIC, field.fieldType().docValuesType());
        IndexableField storedField = fields.get(1);
        assertTrue(storedField.fieldType().stored());
        assertEquals(1457654400000L, storedField.numericValue().longValue());
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return true;
    }

    @Override
    protected List<ExampleMalformedValue> exampleMalformedValues() {
        return List.of(
            exampleMalformedValue("2016-03-99").mapping(mappingWithFormat("strict_date_optional_time||epoch_millis"))
                .errorMatches("failed to parse date field [2016-03-99] with format [strict_date_optional_time||epoch_millis]"),
            exampleMalformedValue("-522000000").mapping(mappingWithFormat("date_optional_time")).errorMatches("too far in the past"),
            exampleMalformedValue("522000000").mapping(mappingWithFormat("date_optional_time")).errorMatches("too far in the future"),
            exampleMalformedValue("2020").mapping(mappingWithFormat("strict_date"))
                .errorMatches("failed to parse date field [2020] with format [strict_date]"),
            exampleMalformedValue("hello world").mapping(mappingWithFormat("strict_date_optional_time"))
                .errorMatches("failed to parse date field [hello world]"),
            exampleMalformedValue("true").mapping(mappingWithFormat("strict_date_optional_time"))
                .errorMatches("failed to parse date field [true]"),
            exampleMalformedValue(b -> b.startObject().field("string", "hello").endObject()).errorMatches(
                "Cannot parse object or array as a date value"
            ).skipInColumnar()
        );
    }

    private CheckedConsumer<XContentBuilder, IOException> mappingWithFormat(String dateFormat) {
        return b -> {
            minimalMapping(b);
            b.field("format", dateFormat);
        };
    }

    public void testChangeFormat() throws IOException {

        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "date").field("format", "epoch_second")));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", 1457654400)));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        IndexableField field = fields.get(0);
        assertEquals(1457654400000L, field.numericValue().longValue());
    }

    public void testChangeLocale() throws IOException {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> b.field("type", "date").field("format", "E, d MMM yyyy HH:mm:ss Z").field("locale", "fr"))
        );

        mapper.parse(source(b -> b.field("field", "mer., 6 déc. 2000 02:55:00 -0800")));
    }

    public void testNullValue() throws IOException {

        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        ParsedDocument doc = mapper.parse(source(b -> b.nullField("field")));
        assertThat(doc.rootDoc().getFields("field"), empty());

        mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "date").field("null_value", "2016-03-11")));

        doc = mapper.parse(source(b -> b.nullField("field")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        IndexableField field = fields.get(0);
        assertEquals(1, field.fieldType().pointIndexDimensionCount());
        assertEquals(8, field.fieldType().pointNumBytes());
        assertEquals("LongField <field:1457654400000>", field.toString());
        assertEquals(DocValuesType.SORTED_NUMERIC, field.fieldType().docValuesType());
        assertEquals(1457654400000L, field.numericValue().longValue());
        assertFalse(field.fieldType().stored());
    }

    public void testNanosNullValue() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        ParsedDocument doc = mapper.parse(source(b -> b.nullField("field")));
        assertThat(doc.rootDoc().getFields("field"), empty());

        MapperService mapperService = createMapperService(
            fieldMapping(b -> b.field("type", "date_nanos").field("null_value", "2016-03-11"))
        );

        DateFieldMapper.DateFieldType ft = (DateFieldMapper.DateFieldType) mapperService.fieldType("field");
        long expectedNullValue = ft.parse("2016-03-11");

        doc = mapperService.documentMapper().parse(source(b -> b.nullField("field")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        IndexableField field = fields.get(0);
        assertEquals(1, field.fieldType().pointIndexDimensionCount());
        assertEquals(8, field.fieldType().pointNumBytes());
        assertEquals(DocValuesType.SORTED_NUMERIC, field.fieldType().docValuesType());
        assertEquals(expectedNullValue, field.numericValue().longValue());
        assertFalse(field.fieldType().stored());
    }

    public void testBadNullValue() throws IOException {

        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(IndexVersions.V_8_0_0, fieldMapping(b -> b.field("type", "date").field("null_value", "foo")))
        );

        assertThat(
            e.getMessage(),
            equalTo(
                "Failed to parse mapping: Error parsing [null_value] on field [field]: "
                    + "failed to parse date field [foo] with format [strict_date_optional_time||epoch_millis]"
            )
        );

        createDocumentMapper(IndexVersions.V_7_9_0, fieldMapping(b -> b.field("type", "date").field("null_value", "foo")));

        assertWarnings("Error parsing [foo] as date in [null_value] on field [field]); [null_value] will be ignored");
    }

    public void testNullConfigValuesFail() {
        Exception e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(fieldMapping(b -> b.field("type", "date").nullField("format")))
        );
        assertThat(e.getMessage(), containsString("[format] on mapper [field] of type [date] must not have a [null] value"));
    }

    public void testTimeZoneParsing() throws Exception {
        final String timeZonePattern = "yyyy-MM-dd" + randomFrom("XXX", "[XXX]", "'['XXX']'");

        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "date").field("format", timeZonePattern)));

        DateFormatter formatter = DateFormatter.forPattern(timeZonePattern);
        final ZoneId randomTimeZone = randomBoolean() ? ZoneId.of(randomFrom("UTC", "CET")) : randomZone();
        final ZonedDateTime randomDate = ZonedDateTime.of(2016, 3, 11, 0, 0, 0, 0, randomTimeZone);

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", formatter.format(randomDate))));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());

        long millis = randomDate.withZoneSameInstant(ZoneOffset.UTC).toInstant().toEpochMilli();
        assertEquals(millis, fields.get(0).numericValue().longValue());
    }

    public void testMergeDate() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "date").field("format", "yyyy/MM/dd")));

        assertThat(mapperService.fieldType("field"), notNullValue());
        assertFalse(mapperService.fieldType("field").isStored());

        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, fieldMapping(b -> b.field("type", "date").field("format", "epoch_millis")))
        );
        assertThat(e.getMessage(), containsString("parameter [format] from [yyyy/MM/dd] to [epoch_millis]"));
    }

    public void testMergeText() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, fieldMapping(b -> b.field("type", "text")))
        );
        assertEquals("mapper [field] cannot be changed from type [date] to [text]", e.getMessage());
    }

    public void testIllegalFormatField() {
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(fieldMapping(b -> b.field("type", "date").field("format", "test_format")))
        );
        assertThat(e.getMessage(), containsString("Invalid format: [test_format]: Unknown pattern letter: t"));
        assertThat(e.getMessage(), containsString("Error parsing [format] on field [field]: Invalid"));
    }

    public void testFetchDocValuesMillis() throws IOException {
        MapperService mapperService = createMapperService(
            fieldMapping(b -> b.field("type", "date").field("format", "strict_date_time||epoch_millis"))
        );
        MappedFieldType ft = mapperService.fieldType("field");
        DocValueFormat format = ft.docValueFormat(null, null);
        String date = "2020-05-15T21:33:02.123Z";
        assertEquals(List.of(date), fetchFromDocValues(mapperService, ft, format, date));
        assertEquals(List.of(date), fetchFromDocValues(mapperService, ft, format, 1589578382123L));
    }

    public void testFormatPreserveNanos() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "date_nanos")));
        DateFieldMapper.DateFieldType ft = (DateFieldMapper.DateFieldType) mapperService.fieldType("field");
        assertEquals(ft.dateTimeFormatter, DateFieldMapper.DEFAULT_DATE_TIME_NANOS_FORMATTER);
        DocValueFormat format = ft.docValueFormat(null, null);
        String date = "2020-05-15T21:33:02.123456789Z";
        assertEquals(List.of(date), fetchFromDocValues(mapperService, ft, format, date));
    }

    public void testFetchDocValuesNanos() throws IOException {
        MapperService mapperService = createMapperService(
            fieldMapping(b -> b.field("type", "date_nanos").field("format", "strict_date_time||epoch_millis"))
        );
        MappedFieldType ft = mapperService.fieldType("field");
        DocValueFormat format = ft.docValueFormat(null, null);
        String date = "2020-05-15T21:33:02.123456789Z";
        assertEquals(List.of(date), fetchFromDocValues(mapperService, ft, format, date));
        assertEquals(List.of("2020-05-15T21:33:02.123Z"), fetchFromDocValues(mapperService, ft, format, 1589578382123L));
    }

    public void testResolutionRounding() {
        final long millis = randomLong();
        assertThat(DateFieldMapper.Resolution.MILLISECONDS.roundDownToMillis(millis), equalTo(millis));
        assertThat(DateFieldMapper.Resolution.MILLISECONDS.roundUpToMillis(millis), equalTo(millis));

        final long nanos = randomNonNegativeLong();
        final long down = DateFieldMapper.Resolution.NANOSECONDS.roundDownToMillis(nanos);
        assertThat(DateUtils.toNanoSeconds(down), lessThanOrEqualTo(nanos));
        try {
            assertThat(DateUtils.toNanoSeconds(down + 1), greaterThan(nanos));
        } catch (IllegalArgumentException e) {
            // ok, down+1 was out of range
        }

        final long up = DateFieldMapper.Resolution.NANOSECONDS.roundUpToMillis(nanos);
        try {
            assertThat(DateUtils.toNanoSeconds(up), greaterThanOrEqualTo(nanos));
        } catch (IllegalArgumentException e) {
            // ok, up may be out of range by 1; we check that up-1 is in range below (as long as it's >0)
            assertThat(up, greaterThan(0L));
        }

        if (up > 0) {
            assertThat(DateUtils.toNanoSeconds(up - 1), lessThan(nanos));
        } else {
            assertThat(up, equalTo(0L));
        }
    }

    /**
     * The max date iso8601 can parse. It'll format much larger dates.
     */
    private static final long MAX_ISO_DATE = DEFAULT_DATE_TIME_FORMATTER.parseMillis("9999-12-12T23:59:59.999Z");

    public void testFetchMillis() throws IOException {
        assertFetch(dateMapperService(), "field", randomLongBetween(0, Long.MAX_VALUE), null);
    }

    public void testFetchMillisFromMillisFormatted() throws IOException {
        assertFetch(dateMapperService(), "field", randomLongBetween(0, Long.MAX_VALUE), "epoch_millis");
    }

    public void testFetchMillisFromMillisFormattedIso8601() throws IOException {
        assertFetch(dateMapperService(), "field", randomLongBetween(0, Long.MAX_VALUE), "iso8601");
    }

    public void testFetchMillisFromIso8601() throws IOException {
        assertFetch(dateMapperService(), "field", DEFAULT_DATE_TIME_FORMATTER.formatMillis(randomLongBetween(0, MAX_ISO_DATE)), "iso8601");
    }

    public void testFetchMillisFromIso8601Nanos() throws IOException {
        assertFetch(dateMapperService(), "field", randomIs8601Nanos(MAX_ISO_DATE), null);
    }

    public void testFetchMillisFromIso8601NanosFormatted() throws IOException {
        assertFetch(dateMapperService(), "field", randomIs8601Nanos(MAX_ISO_DATE), "strict_date_optional_time_nanos");
    }

    /**
     * Tests round tripping a date with nanosecond resolution through doc
     * values and field fetching via the {@code date} field. We expect this to
     * lose precision because the {@code date} field only supports millisecond
     * resolution. But its important that this lose precision in the same
     * way.
     */
    public void testFetchMillisFromRoundedNanos() throws IOException {
        assertFetch(dateMapperService(), "field", randomDecimalNanos(MAX_ISO_DATE), null);
    }

    /**
     * Tests round tripping a date with nanosecond resolution through doc
     * values and field fetching via the {@code date} field with a specific
     * format. We expect this to lose precision because the {@code date}
     * field only supports millisecond resolution. But its important that
     * this lose precision in the same way.
     */
    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/70085") // Fails about 1/1000 of the time because of rounding.
    public void testFetchMillisFromFixedNanos() throws IOException {
        assertFetch(dateMapperService(), "field", new BigDecimal(randomDecimalNanos(MAX_ISO_DATE)), null);
    }

    private MapperService dateMapperService() throws IOException {
        return createMapperService(mapping(b -> b.startObject("field").field("type", "date").endObject()));
    }

    /**
     * The maximum valid nanosecond date in milliseconds since epoch.
     */
    private static final long MAX_NANOS = DateUtils.MAX_NANOSECOND_INSTANT.toEpochMilli();

    public void testFetchNanos() throws IOException {
        assertFetch(dateNanosMapperService(), "field", randomLongBetween(0, MAX_NANOS), null);
    }

    public void testFetchNanosFromMillisFormatted() throws IOException {
        assertFetch(dateNanosMapperService(), "field", randomLongBetween(0, MAX_NANOS), "epoch_millis");
    }

    public void testFetchNanosFromMillisFormattedIso8601() throws IOException {
        assertFetch(dateNanosMapperService(), "field", randomLongBetween(0, MAX_NANOS), "iso8601");
    }

    public void testFetchNanosFromIso8601Nanos() throws IOException {
        assertFetch(dateNanosMapperService(), "field", randomIs8601Nanos(MAX_NANOS), null);
    }

    public void testFetchNanosFromIso8601NanosFormatted() throws IOException {
        assertFetch(dateNanosMapperService(), "field", randomIs8601Nanos(MAX_NANOS), "strict_date_optional_time_nanos");
    }

    public void testFetchNanosFromRoundedNanos() throws IOException {
        assertFetch(dateNanosMapperService(), "field", randomDecimalNanos(MAX_NANOS), null);
    }

    /**
     * Maximum date we can round trip through {@code date_nanos} without
     * losing precision right now. We hope to be able to make this
     * {@link #MAX_NANOS} soon.
     * <p>
     * Given the maximum precise value for a double (9,007,199,254,740,992)
     * I'd expect this to be 1970-04-15T05:59:59.253Z but that causes
     * errors. I'm curious about why but not curious enough to track it down.
     */
    private static final long MAX_MILLIS_DOUBLE_NANOS_KEEPS_PRECISION = DEFAULT_DATE_TIME_FORMATTER.parseMillis("1970-04-10T00:00:00.000Z");

    /**
     * Tests round tripping a date with nanosecond resolution through doc
     * values and field fetching via the {@code date_nanos} field.
     */
    public void testFetchNanosFromFixedNanos() throws IOException {
        assertFetch(dateNanosMapperService(), "field", new BigDecimal(randomDecimalNanos(MAX_MILLIS_DOUBLE_NANOS_KEEPS_PRECISION)), null);
    }

    /**
     * Tests round tripping a date with nanosecond resolution through doc
     * values and field fetching via the {@code date_nanos} field when there
     * is a format.
     */
    public void testFetchNanosFromFixedNanosFormatted() throws IOException {
        assertFetch(
            dateNanosMapperService(),
            "field",
            new BigDecimal(randomDecimalNanos(MAX_MILLIS_DOUBLE_NANOS_KEEPS_PRECISION)),
            "strict_date_optional_time_nanos"
        );
    }

    @Override
    protected void randomFetchTestFieldConfig(XContentBuilder b) throws IOException {
        b.field("type", randomBoolean() ? "date" : "date_nanos");
    }

    @Override
    protected String randomFetchTestFormat() {
        // TODO more choices! The test should work fine even for choices that throw out a ton of precision.
        return switch (randomInt(2)) {
            case 0 -> null;
            case 1 -> "epoch_millis";
            case 2 -> "iso8601";
            default -> throw new IllegalStateException();
        };
    }

    @Override
    protected Object generateRandomInputValue(MappedFieldType ft) {
        switch (((DateFieldType) ft).resolution()) {
            case MILLISECONDS:
                if (randomBoolean()) {
                    return randomIs8601Nanos(MAX_ISO_DATE);
                }
                return randomLongBetween(0, Long.MAX_VALUE);
            case NANOSECONDS:
                return switch (randomInt(2)) {
                    case 0 -> randomLongBetween(0, MAX_NANOS);
                    case 1 -> randomIs8601Nanos(MAX_NANOS);
                    case 2 -> new BigDecimal(randomDecimalNanos(MAX_MILLIS_DOUBLE_NANOS_KEEPS_PRECISION));
                    default -> throw new IllegalStateException();
                };
            default:
                throw new IllegalStateException();
        }
    }

    private MapperService dateNanosMapperService() throws IOException {
        return createMapperService(mapping(b -> b.startObject("field").field("type", "date_nanos").endObject()));
    }

    private String randomIs8601Nanos(long maxMillis) {
        String date = DateFieldMapper.DEFAULT_DATE_TIME_NANOS_FORMATTER.formatMillis(randomLongBetween(0, maxMillis));
        date = date.substring(0, date.length() - 1);  // Strip off trailing "Z"
        return date + Strings.format("%06d", between(0, 999999)) + "Z";  // Add nanos and the "Z"
    }

    private String randomDecimalNanos(long maxMillis) {
        return Long.toString(randomLongBetween(0, maxMillis)) + "." + between(0, 999999);
    }

    public void testScriptAndPrecludedParameters() {
        {
            Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
                b.field("type", "date");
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
                b.field("type", "date");
                b.field("script", "test");
                b.field("ignore_malformed", "true");
            })));
            assertThat(
                e.getMessage(),
                equalTo("Failed to parse mapping: Field [ignore_malformed] cannot be set in conjunction with field [script]")
            );
        }
    }

    public void testIgnoreMalformedWithObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "date");
            b.field("ignore_malformed", true);
        }));
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("field").field("string", "hello").endObject()));
        assertThat(doc.rootDoc().getFields("field"), empty());
    }

    public void testObjectValueWithoutIgnoreMalformed() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "date")));
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startObject("field").field("string", "hello").endObject()))
        );
        assertThat(e.getCause().getMessage(), containsString("Cannot parse object or array as a date value"));
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        return syntheticSourceSupportInternal(ignoreMalformed, true, false);
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupportColumnar(boolean ignoreMalformed) {
        return syntheticSourceSupportInternal(ignoreMalformed, true, true);
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupportForKeepTests(boolean ignoreMalformed, Mapper.SourceKeepMode sourceKeepMode) {
        // Serializing and deserializing BigDecimal values may lead to parsing errors, a test artifact.
        return syntheticSourceSupportInternal(ignoreMalformed, false, false);
    }

    private SyntheticSourceSupport syntheticSourceSupportInternal(boolean ignoreMalformed, boolean allowBigDecimal, boolean isColumnar) {
        return new SyntheticSourceSupport() {
            private final DateFieldMapper.Resolution resolution = randomFrom(DateFieldMapper.Resolution.values());
            private final Object nullValue = usually()
                ? null
                : randomValueOtherThanMany(
                    v -> v instanceof BigDecimal,  // BigDecimal values don't parse properly so limit the test to others
                    () -> randomValue()
                );
            private final DateFormatter formatter = resolution == DateFieldMapper.Resolution.MILLISECONDS
                ? DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER
                : DateFieldMapper.DEFAULT_DATE_TIME_NANOS_FORMATTER;
            // date fields have doc_values enabled by default, so multi_value: false can be requested in columnar mode.
            private final boolean enforceSingleValue = isColumnar && randomBoolean();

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
                    Value v = generateValue();
                    if (v.malformedOutput != null) {
                        return new SyntheticSourceExample(v.input, v.malformedOutput, this::mapping);
                    }

                    return new SyntheticSourceExample(v.input, v.output, this::mapping);
                }

                List<Value> values = randomList(1, maxValues, this::generateValue);
                List<Object> in = values.stream().map(Value::input).toList();

                Stream<Value> nonMalformed = values.stream().filter(v -> v.malformedOutput == null);
                if (isColumnar == false) {
                    nonMalformed = nonMalformed.sorted(
                        Comparator.comparing(
                            v -> Instant.from(formatter.parse(v.input == null ? nullValue.toString() : v.input.toString()))
                        )
                    );
                }
                List<String> outputFromDocValues = nonMalformed.map(Value::output).toList();

                // Columnar indices route malformed values to the UNSORTED ._on_failure column (encounter order);
                // non-columnar indices use the SORTED ._ignore_malformed column.
                Stream<Object> malformedStream = values.stream().filter(v -> v.malformedOutput != null).map(Value::malformedOutput);
                List<Object> malformedOutput = (isColumnar
                    ? malformedStream
                    : malformedStream.sorted(SyntheticSourceMalformedValueSorter.comparator())).toList();

                // Malformed values are always last in the implementation.
                List<Object> outList = Stream.concat(outputFromDocValues.stream(), malformedOutput.stream()).toList();
                Object out = outList.size() == 1 ? outList.get(0) : outList;

                return new SyntheticSourceExample(in, out, this::mapping);
            }

            private record Value(Object input, String output, Object malformedOutput) {}

            private Value generateValue() {
                if (nullValue != null && randomBoolean()) {
                    return new Value(null, outValue(nullValue), null);
                }
                // Different malformed values are tested in #exampleMalformedValues().
                // Here we only verify behavior of arrays that contain malformed
                // values since there are modifications specific to synthetic source.
                if (ignoreMalformed && randomBoolean()) {
                    var malformedInput = randomAlphaOfLengthBetween(1, 10);
                    return new Value(malformedInput, null, malformedInput);
                }

                Object in = randomValue();
                String out = outValue(in);
                return new Value(in, out, null);
            }

            private Object randomValue() {
                switch (resolution) {
                    case MILLISECONDS:
                        if (randomBoolean()) {
                            return randomIs8601Nanos(MAX_ISO_DATE);
                        }
                        return randomLongBetween(0, MAX_ISO_DATE);
                    case NANOSECONDS:
                        return switch (randomInt(allowBigDecimal ? 2 : 1)) {
                            case 0 -> randomLongBetween(0, MAX_NANOS);
                            case 1 -> randomIs8601Nanos(MAX_NANOS);
                            case 2 -> new BigDecimal(randomDecimalNanos(MAX_MILLIS_DOUBLE_NANOS_KEEPS_PRECISION));
                            default -> throw new IllegalStateException();
                        };
                    default:
                        throw new IllegalStateException();
                }
            }

            private String outValue(Object in) {
                return formatter.format(formatter.parse(in.toString()));
            }

            private void mapping(XContentBuilder b) throws IOException {
                b.field("type", resolution.type());
                if (nullValue != null) {
                    b.field("null_value", nullValue);
                }
                if (ignoreMalformed) {
                    b.field("ignore_malformed", true);
                }
                if (enforceSingleValue) {
                    b.field("multi_value", false);
                }
            }

            @Override
            public List<SyntheticSourceInvalidExample> invalidExample() throws IOException {
                return List.of();
            }
        };
    }

    protected IngestScriptSupport ingestScriptSupport() {
        return new IngestScriptSupport() {
            @Override
            protected DateFieldScript.Factory emptyFieldScript() {
                return (fieldName, params, searchLookup, formatter, onScriptError) -> ctx -> new DateFieldScript(
                    fieldName,
                    params,
                    searchLookup,
                    formatter,
                    OnScriptError.FAIL,
                    ctx
                ) {
                    @Override
                    public void execute() {}
                };
            }

            @Override
            protected DateFieldScript.Factory nonEmptyFieldScript() {
                return (fieldName, params, searchLookup, formatter, onScriptError) -> ctx -> new DateFieldScript(
                    fieldName,
                    params,
                    searchLookup,
                    formatter,
                    OnScriptError.FAIL,
                    ctx
                ) {
                    @Override
                    public void execute() {
                        emit(1649343081000L);
                    }
                };
            }
        };
    }

    public void testLegacyField() throws Exception {
        // check that unknown date formats are treated leniently on old indices
        MapperService service = createMapperService(IndexVersion.fromId(5000099), Settings.EMPTY, () -> false, mapping(b -> {
            b.startObject("mydate");
            b.field("type", "date");
            b.field("format", "unknown-format");
            b.endObject();
        }));
        assertThat(service.fieldType("mydate"), instanceOf(DateFieldType.class));
        assertEquals(DEFAULT_DATE_TIME_FORMATTER, ((DateFieldType) service.fieldType("mydate")).dateTimeFormatter);

        // check that date format can be updated
        merge(service, mapping(b -> {
            b.startObject("mydate");
            b.field("type", "date");
            b.field("format", "YYYY/MM/dd");
            b.endObject();
        }));
        assertThat(service.fieldType("mydate"), instanceOf(DateFieldType.class));
        assertNotEquals(DEFAULT_DATE_TIME_FORMATTER, ((DateFieldType) service.fieldType("mydate")).dateTimeFormatter);
    }

    public void testLegacyIndexRespectsDocValuesFalse() throws IOException {
        MapperService service = createMapperService(IndexVersion.fromId(5000099), fieldMapping(b -> {
            b.field("type", "date");
            b.field("doc_values", false);
        }));
        MappedFieldType ft = service.fieldType("field");
        assertFalse(ft.hasDocValues());
        assertEquals(IndexType.NONE, ft.indexType());
        SearchExecutionContext context = createSearchExecutionContext(service);
        Exception e = expectThrows(IllegalArgumentException.class, () -> ft.termQuery("2020-01-01", context));
        assertThat(e.getMessage(), containsString("of legacy index since it does not have doc values"));
    }

    private static IndexSettings buildIndexSettings(IndexVersion indexVersion) {
        return new IndexSettings(
            new IndexMetadata.Builder("index").settings(indexSettings(indexVersion, 1, 1).build()).build(),
            Settings.EMPTY
        );
    }

    public void testLegacyDateFormatName() {

        // BWC compatible index, e.g 7.x
        IndexVersion indexVersion = IndexVersionUtils.randomVersionBetween(
            IndexVersions.V_7_0_0,
            IndexVersionUtils.getPreviousVersion(IndexVersions.V_8_0_0)
        );

        DateFieldMapper.Builder builder = new DateFieldMapper.Builder(
            "format",
            DateFieldMapper.Resolution.MILLISECONDS,
            null,
            mock(ScriptService.class),
            buildIndexSettings(indexVersion)
        );

        // Check that we allow the use of camel case date formats on 7.x indices
        @SuppressWarnings("unchecked")
        FieldMapper.Parameter<String> formatParam = formatParameter(builder);
        formatParam.parse("date_time_format", mock(MappingParserContext.class), "strictDateOptionalTime");
        builder.buildFormatter(); // shouldn't throw exception

        formatParam.parse("date_time_format", mock(MappingParserContext.class), "strictDateOptionalTime||strictDateOptionalTimeNanos");
        builder.buildFormatter(); // shouldn't throw exception

        DateFieldMapper.Builder newFieldBuilder = new DateFieldMapper.Builder(
            "format",
            DateFieldMapper.Resolution.MILLISECONDS,
            null,
            mock(ScriptService.class),
            buildIndexSettings(IndexVersion.current())
        );

        @SuppressWarnings("unchecked")
        final FieldMapper.Parameter<String> newFormatParam = formatParameter(newFieldBuilder);

        // Check that we don't allow the use of camel case date formats on 8.x indices
        assertEquals(
            "Error parsing [format] on field [format]: Invalid format: [strictDateOptionalTime]: Unknown pattern letter: t",
            expectThrows(IllegalArgumentException.class, () -> {
                newFormatParam.parse("date_time_format", mock(MappingParserContext.class), "strictDateOptionalTime");
                assertEquals("strictDateOptionalTime", newFormatParam.getValue());
                newFieldBuilder.buildFormatter();
            }).getMessage()
        );

    }

    protected boolean supportsBulkLongBlockReading() {
        return true;
    }

    public void testSingletonLongBulkBlockReadingManyValues() throws Exception {
        final String mappings = """
                {
                    "_doc" : {
                        "properties": {
                            "@timestamp": {
                                "type": "date",
                                "ignore_malformed": false
                            }
                        }
                    }
                }
            """;
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).put("index.mode", "logsdb").build();
        var mapperService = createMapperService(settings, mappings);
        try (Directory directory = newDirectory()) {
            int from = 0;
            int to = 10_000;
            IndexWriterConfig iwc = new IndexWriterConfig(new MockAnalyzer(random()));
            iwc.setLeafSorter(DataStream.TIMESERIES_LEAF_READERS_SORTER);
            iwc.setIndexSort(new Sort(new SortField("@timestamp", SortField.Type.LONG, true)));
            iwc.setCodec(TestUtil.alwaysDocValuesFormat(new ES819Version3TSDBDocValuesFormat()));
            try (IndexWriter iw = new IndexWriter(directory, iwc)) {
                for (long i = from; i < to; i++) {
                    LuceneDocument doc = new LuceneDocument();
                    doc.add(new NumericDocValuesField("@timestamp", i));
                    iw.addDocument(doc);
                }
                iw.forceMerge(1);
            }
            var mockBlockContext = mock(MappedFieldType.BlockLoaderContext.class);
            IndexMetadata indexMetadata = new IndexMetadata.Builder("index").settings(settings).build();
            IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
            when(mockBlockContext.indexSettings()).thenReturn(indexSettings);
            var blockLoader = mapperService.fieldType("@timestamp").blockLoader(mockBlockContext);
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                LeafReaderContext context = reader.leaves().get(0);
                // One big doc block
                CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
                try (var columnReader = (AbstractNumericBlockLoader.Singleton) blockLoader.columnAtATimeReader(context).apply(breaker)) {
                    assertThat(columnReader.numericDocValues(), instanceOf(BlockLoader.OptionalColumnAtATimeReader.class));
                    var docBlock = TestBlock.docs(IntStream.range(from, to).toArray());
                    var block = (TestBlock) columnReader.read(TestBlock.factory(), docBlock, 0, false);
                    assertThat(block.size(), equalTo(to - from));
                    for (int i = 0; i < block.size(); i++) {
                        assertThat(block.get(i), equalTo(to - i - 1L));
                    }
                }
                // Smaller doc blocks
                int docBlockSize = 1000;
                try (var columnReader = (AbstractNumericBlockLoader.Singleton) blockLoader.columnAtATimeReader(context).apply(breaker)) {
                    assertThat(columnReader.numericDocValues(), instanceOf(BlockLoader.OptionalColumnAtATimeReader.class));
                    for (int i = from; i < to; i += docBlockSize) {
                        var docBlock = TestBlock.docs(IntStream.range(i, i + docBlockSize).toArray());
                        var block = (TestBlock) columnReader.read(TestBlock.factory(), docBlock, 0, false);
                        assertThat(block.size(), equalTo(docBlockSize));
                        for (int j = 0; j < block.size(); j++) {
                            long expected = to - ((long) docBlockSize * (i / docBlockSize)) - j - 1L;
                            assertThat(block.get(j), equalTo(expected));
                        }
                    }
                }
                // One smaller doc block:
                try (var columnReader = (AbstractNumericBlockLoader.Singleton) blockLoader.columnAtATimeReader(context).apply(breaker)) {
                    assertThat(columnReader.numericDocValues(), instanceOf(BlockLoader.OptionalColumnAtATimeReader.class));
                    var docBlock = TestBlock.docs(IntStream.range(1010, 2020).toArray());
                    var block = (TestBlock) columnReader.read(TestBlock.factory(), docBlock, 0, false);
                    assertThat(block.size(), equalTo(1010));
                    for (int i = 0; i < block.size(); i++) {
                        long expected = 8990 - i - 1L;
                        assertThat(block.get(i), equalTo(expected));
                    }
                }
                // Read two tiny blocks:
                try (var columnReader = (AbstractNumericBlockLoader.Singleton) blockLoader.columnAtATimeReader(context).apply(breaker)) {
                    assertThat(columnReader.numericDocValues(), instanceOf(BlockLoader.OptionalColumnAtATimeReader.class));
                    var docBlock = TestBlock.docs(IntStream.range(32, 64).toArray());
                    var block = (TestBlock) columnReader.read(TestBlock.factory(), docBlock, 0, false);
                    assertThat(block.size(), equalTo(32));
                    for (int i = 0; i < block.size(); i++) {
                        long expected = 9968 - i - 1L;
                        assertThat(block.get(i), equalTo(expected));
                    }

                    docBlock = TestBlock.docs(IntStream.range(64, 96).toArray());
                    block = (TestBlock) columnReader.read(TestBlock.factory(), docBlock, 0, false);
                    assertThat(block.size(), equalTo(32));
                    for (int i = 0; i < block.size(); i++) {
                        long expected = 9936 - i - 1L;
                        assertThat(block.get(i), equalTo(expected));
                    }
                }
            }
        }
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        return List.of(
            new SortShortcutSupport(
                IndexVersion.current(),
                Settings.builder().put("index.mode", "logsdb").put("index.logsdb.sort_on_host_name", true).build(),
                "@timestamp",
                b -> b.field("type", "date").field("ignore_malformed", false),
                b -> b.startObject("host.name").field("type", "keyword").endObject(),
                b -> b.field("@timestamp", "2025-10-30T00:00:00").field("host.name", "foo"),
                Assert::assertNotNull
            ),
            new SortShortcutSupport(b -> b.field("type", "date"), b -> b.field("field", "2025-10-30T00:00:00"), true),
            new SortShortcutSupport(b -> b.field("type", "date_nanos"), b -> b.field("field", "2025-10-30T00:00:00"), true),
            new SortShortcutSupport(
                IndexVersion.fromId(5000099),
                b -> b.field("type", "date"),
                b -> b.field("field", "2025-10-30T00:00:00"),
                false
            ),
            new SortShortcutSupport(
                IndexVersion.fromId(5000099),
                b -> b.field("type", "date_nanos"),
                b -> b.field("field", "2025-10-30T00:00:00"),
                false
            )
        );
    }

    public void testColumnarDateArrayOrderRoundTrip() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.name()).build();
        // Use epoch_millis format so input numbers and synthetic-source output both serialize as raw millis strings without ambiguity.
        DocumentMapper mapper = createMapperService(
            settings,
            mapping(b -> b.startObject("field").field("type", "date").field("format", "epoch_millis").endObject())
        ).documentMapper();
        // Cap at year ~2096 to stay well within Java's date range.
        long v1 = randomLongBetween(0L, 4_000_000_000_000L);
        long v2 = randomLongBetween(0L, 4_000_000_000_000L);
        long v3 = randomLongBetween(0L, 4_000_000_000_000L);
        // Out-of-order with v2 duplicated — sorted-deduped output would collapse the run.
        String src = syntheticSource(mapper, b -> b.array("field", v2, v1, v3, v2));
        // epoch_millis values are emitted as quoted strings under strict columnar synthetic source.
        assertThat(src, containsString("\"field\":[\"" + v2 + "\",\"" + v1 + "\",\"" + v3 + "\",\"" + v2 + "\"]"));
    }

    /**
     * A strictly columnar index drops every null that remains after {@code null_value} (see {@link ColumnarNullPolicy}). Date keeps
     * array order in the offsets sidecar like the mappers that {@link OffsetDocValuesLoaderTestCase} covers, but has no subclass of it.
     */
    public void testColumnarDateDropsNulls() throws IOException {
        assumeTrue("behind a feature flag", ColumnarNullPolicy.FEATURE_FLAG.isEnabled());
        DocumentMapper mapper = columnarDateMapper(IndexVersion.current());
        String absent = syntheticSource(mapper, b -> {});
        assertEquals(absent, syntheticSource(mapper, b -> b.nullField("field")));
        assertEquals(absent, syntheticSource(mapper, b -> b.startObject("obj").nullField("field").endObject()));
        assertEquals(absent, syntheticSource(mapper, b -> b.startArray("field").nullValue().nullValue().endArray()));

        long value = randomLongBetween(0L, 4_000_000_000_000L);
        String valueOnly = syntheticSource(mapper, b -> b.field("field", value));
        assertEquals(valueOnly, syntheticSource(mapper, b -> b.startArray("field").nullValue().value(value).endArray()));
        assertEquals(valueOnly, syntheticSource(mapper, b -> b.startArray("field").value(value).nullValue().endArray()));

        // The remaining values keep their order and their duplicates, which the offsets sidecar is still written for.
        long v1 = randomLongBetween(0L, 4_000_000_000_000L);
        long v2 = randomValueOtherThan(v1, () -> randomLongBetween(0L, 4_000_000_000_000L));
        assertEquals(
            "{\"field\":[\"" + v2 + "\",\"" + v1 + "\",\"" + v2 + "\"]}",
            syntheticSource(mapper, b -> b.startArray("field").value(v2).nullValue().value(v1).value(v2).endArray())
        );
    }

    /**
     * In a strictly columnar index created before {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG} a null counts only as
     * an element of the field's own array.
     */
    public void testLegacyColumnarDateKeepsOnlyNullsInsideTheFieldsArray() throws IOException {
        DocumentMapper mapper = columnarDateMapper(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG)
        );
        String absent = syntheticSource(mapper, b -> {});
        assertEquals(absent, syntheticSource(mapper, b -> b.nullField("field")));
        assertEquals(absent, syntheticSource(mapper, b -> b.startObject("obj").nullField("field").endObject()));

        long value = randomLongBetween(0L, 4_000_000_000_000L);
        assertEquals(
            syntheticSource(mapper, b -> b.startArray("obj").startObject().field("field", value).endObject().endArray()),
            syntheticSource(mapper, b -> {
                b.startArray("obj");
                b.startObject().nullField("field").endObject();
                b.startObject().field("field", value).endObject();
                b.endArray();
            })
        );
        assertEquals(
            "{\"field\":[null,\"" + value + "\"]}",
            syntheticSource(mapper, b -> b.startArray("field").nullValue().value(value).endArray())
        );
        assertEquals("{\"field\":[null,null]}", syntheticSource(mapper, b -> b.startArray("field").nullValue().nullValue().endArray()));
    }

    private DocumentMapper columnarDateMapper(IndexVersion version) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.name()).build();
        return createMapperService(version, settings, mapping(b -> {
            b.startObject("field").field("type", "date").field("format", "epoch_millis").endObject();
            b.startObject("obj").startObject("properties");
            b.startObject("field").field("type", "date").field("format", "epoch_millis").endObject();
            b.endObject().endObject();
        })).documentMapper();
    }

    @Override
    protected List<CheckedConsumer<XContentBuilder, IOException>> fieldMappingsForIndexSortRangeTest() {
        return List.of(b -> {
            minimalMapping(b);
            b.field("index", false);
        }, b -> {
            minimalMapping(b);
            b.field("index", true);
        });
    }

    @SuppressWarnings("unchecked")
    private static FieldMapper.Parameter<String> formatParameter(DateFieldMapper.Builder builder) {
        for (FieldMapper.Parameter<?> parameter : builder.getParameters()) {
            if (parameter.name.equals("format")) {
                return (FieldMapper.Parameter<String>) parameter;
            }
        }
        throw new AssertionError("no [format] parameter");
    }

    public void testScriptedFieldIsNotStaticallySingleValued() throws IOException {
        assertScriptedFieldIsNotStaticallySingleValued("non-empty");
    }

}
