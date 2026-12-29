/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentString;
import org.junit.AssumptionViolatedException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.index.query.RangeQueryBuilder.GTE_FIELD;
import static org.elasticsearch.index.query.RangeQueryBuilder.GT_FIELD;
import static org.elasticsearch.index.query.RangeQueryBuilder.LTE_FIELD;
import static org.elasticsearch.index.query.RangeQueryBuilder.LT_FIELD;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.startsWith;

public abstract class RangeFieldMapperTests extends MapperTestCase {

    protected static final String DATE_FORMAT = "uuuu-MM-dd HH:mm:ss.SSS||yyyy-MM-dd HH:mm:ss||yyyy-MM-dd||epoch_millis";

    @Override
    protected boolean supportsSearchLookup() {
        return false;
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return false;
    }

    @Override
    protected boolean supportsDocValuesSkippers() {
        return false;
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

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck("doc_values", b -> b.field("doc_values", false));
        checker.registerConflictCheck("index", b -> b.field("index", false));
        checker.registerConflictCheck("store", b -> b.field("store", true));
        checker.registerUpdateCheck("coerce", b -> b.field("coerce", false), m -> assertFalse(((RangeFieldMapper) m).coerce()));
        if (rangeType() == RangeType.DATE) {
            checker.registerConflictCheck("locale", b -> b.field("locale", "en_gb"));
            checker.registerConflictCheck("format", fieldMapping(b -> {
                b.field("type", "date_range");
                b.field("format", DATE_FORMAT);
            }), fieldMapping(b -> {
                b.field("type", "date_range");
                b.field("format", "epoch_millis");
            }));
        } else {
            checker.registerIgnoredParameter("locale");
            checker.registerIgnoredParameter("format");
        }
    }

    private String getFromField() {
        return random().nextBoolean() ? GT_FIELD.getPreferredName() : GTE_FIELD.getPreferredName();
    }

    private String getToField() {
        return random().nextBoolean() ? LT_FIELD.getPreferredName() : LTE_FIELD.getPreferredName();
    }

    protected abstract XContentBuilder rangeSource(XContentBuilder in) throws IOException;

    protected final XContentBuilder rangeSource(XContentBuilder in, String lower, String upper) throws IOException {
        return in.startObject("field").field(getFromField(), lower).field(getToField(), upper).endObject();
    }

    @Override
    protected final Object getSampleValueForDocument() {
        return Collections.emptyMap();
    }

    @Override
    protected final Object getSampleObjectForDocument() {
        return getSampleValueForDocument();
    }

    @Override
    protected Object getSampleValueForQuery() {
        return rangeValue();
    }

    public final void testDefaults() throws Exception {

        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        ParsedDocument doc = mapper.parse(source(this::rangeSource));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        IndexableField dvField = fields.get(0);
        assertEquals(DocValuesType.BINARY, dvField.fieldType().docValuesType());

        IndexableField pointField = fields.get(1);
        assertEquals(2, pointField.fieldType().pointIndexDimensionCount());
        assertFalse(pointField.fieldType().stored());
    }

    @Override
    public final void testNotIndexed() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("index", false);
        }));
        ParsedDocument doc = mapper.parse(source(this::rangeSource));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertEquals(IndexOptions.NONE, fields.get(0).fieldType().indexOptions());
    }

    public final void testNoDocValues() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("doc_values", false);
        }));
        ParsedDocument doc = mapper.parse(source(this::rangeSource));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        IndexableField pointField = fields.get(0);
        assertEquals(2, pointField.fieldType().pointIndexDimensionCount());
    }

    protected abstract String storedValue();

    public final void testStore() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("store", true);
        }));
        ParsedDocument doc = mapper.parse(source(this::rangeSource));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(3, fields.size());
        IndexableField dvField = fields.get(0);
        assertEquals(DocValuesType.BINARY, dvField.fieldType().docValuesType());
        IndexableField pointField = fields.get(1);
        assertEquals(2, pointField.fieldType().pointIndexDimensionCount());
        IndexableField storedField = fields.get(2);
        assertTrue(storedField.fieldType().stored());
        assertThat(storedField.stringValue(), containsString(storedValue()));
    }

    protected boolean supportsCoerce() {
        return true;
    }

    public final void testCoerce() throws IOException {
        assumeTrue("Type does not support coerce", supportsCoerce());

        DocumentMapper mapper2 = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("coerce", false);
        }));

        Exception e = expectThrows(
            DocumentParsingException.class,
            () -> mapper2.parse(source(b -> b.startObject("field").field(getFromField(), "5.2").field(getToField(), "10").endObject()))
        );
        assertThat(e.getCause().getMessage(), containsString("passed as String"));
    }

    protected boolean supportsDecimalCoerce() {
        return true;
    }

    public final void testDecimalCoerce() throws IOException {
        assumeTrue("Type does not support decimal coerce", supportsDecimalCoerce());
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        ParsedDocument doc1 = mapper.parse(
            source(
                b -> b.startObject("field")
                    .field(GT_FIELD.getPreferredName(), "2.34")
                    .field(LT_FIELD.getPreferredName(), "5.67")
                    .endObject()
            )
        );

        ParsedDocument doc2 = mapper.parse(
            source(b -> b.startObject("field").field(GT_FIELD.getPreferredName(), "2").field(LT_FIELD.getPreferredName(), "5").endObject())
        );

        List<IndexableField> fields1 = doc1.rootDoc().getFields("field");
        List<IndexableField> fields2 = doc2.rootDoc().getFields("field");

        assertEquals(fields1.get(1).binaryValue(), fields2.get(1).binaryValue());
    }

    protected abstract Object rangeValue();

    /** {@link RangeEscfSchema} writes ranges without this mapper, so its field names must be the ones this mapper parses. */
    public final void testParseEscfSchemaFieldNames() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        // Both bounds are included, as the random bounds may be equal, which an excluded bound would make an empty range
        Tuple<Object, Object> bounds = randomInclusiveBounds();
        ParsedDocument doc = mapper.parse(
            source(
                b -> b.startObject("field")
                    .field(RangeEscfSchema.lowerField(true), bounds.v1())
                    .field(RangeEscfSchema.upperField(true), bounds.v2())
                    .endObject()
            )
        );
        assertNotNull(doc.rootDoc().getField("field"));
    }

    /**
     * A range without one of its bounds leaves the field of that bound absent, which is read as unbounded. This also parses the
     * fields of the excluded bounds, one at a time, so that the range is never empty.
     */
    public final void testParseEscfSchemaFieldNamesWithoutABound() throws IOException {
        Tuple<Object, Object> bounds = randomInclusiveBounds();
        for (boolean include : new boolean[] { true, false }) {
            assertNullBounds(b -> b.startObject("field").field(RangeEscfSchema.upperField(include), bounds.v2()).endObject(), true, false);
            assertNullBounds(b -> b.startObject("field").field(RangeEscfSchema.lowerField(include), bounds.v1()).endObject(), false, true);
        }
    }

    /** The bounds written to the fields of {@link RangeEscfSchema} are a range for this mapper, wherever they were written to. */
    public final void testParseWhatIsWrittenToTheEscfSchemaFields() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        // Both bounds are included, as the random bounds may be equal, which an excluded bound would make an empty range
        Tuple<Object, Object> bounds = randomInclusiveBounds();
        for (SourceToParse source : sourcesOfWrittenObject("field", sink -> {
            sink.stringField(RangeEscfSchema.lower(true), utf8(bounds.v1()));
            sink.stringField(RangeEscfSchema.upper(true), utf8(bounds.v2()));
        })) {
            assertNotNull(mapper.parse(source).rootDoc().getField("field"));
        }
        for (boolean include : new boolean[] { true, false }) {
            assertThat(RangeEscfSchema.lower(include).name(), equalTo(RangeEscfSchema.lowerField(include)));
            assertThat(RangeEscfSchema.upper(include).name(), equalTo(RangeEscfSchema.upperField(include)));
        }
    }

    private static XContentString.UTF8Bytes utf8(Object value) {
        return new XContentString.UTF8Bytes(value.toString().getBytes(StandardCharsets.UTF_8));
    }

    public final void testNullField() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument doc = mapper.parse(source(b -> b.nullField("field")));
        assertNull(doc.rootDoc().get("field"));
    }

    private void assertNullBounds(CheckedConsumer<XContentBuilder, IOException> toCheck, boolean checkMin, boolean checkMax)
        throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("store", true);
        }));

        ParsedDocument doc1 = mapper.parse(source(toCheck));
        ParsedDocument doc2 = mapper.parse(source(b -> b.startObject("field").endObject()));
        String[] full = storedValue(doc2).split(" : ");
        String storedValue = storedValue(doc1);
        if (checkMin) {
            assertThat(storedValue, startsWith(full[0]));
        }
        if (checkMax) {
            assertThat(storedValue, endsWith(full[1]));
        }
    }

    private static String storedValue(ParsedDocument doc) {
        assertEquals(3, doc.rootDoc().getFields("field").size());
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        IndexableField storedField = fields.get(2);
        return storedField.stringValue();
    }

    public final void testNullBounds() throws IOException {

        // null, null => min, max
        assertNullBounds(b -> b.startObject("field").nullField("gte").nullField("lte").endObject(), true, true);

        // null, val => min, val
        Object val = rangeValue();
        assertNullBounds(b -> b.startObject("field").nullField("gte").field("lte", val).endObject(), true, false);

        // val, null -> val, max
        assertNullBounds(b -> b.startObject("field").field("gte", val).nullField("lte").endObject(), false, true);
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        assumeTrue("test setup only supports numeric ranges", rangeType().isNumeric());

        return new SyntheticSourceSupport() {
            @Override
            public SyntheticSourceExample example(int maxValues) throws IOException {
                if (randomBoolean()) {
                    var range = randomRangeForSyntheticSourceTest();
                    return new SyntheticSourceExample(range.toInput(), range.toExpectedSyntheticSource(), this::mapping);
                }

                var values = randomList(1, maxValues, () -> randomRangeForSyntheticSourceTest());
                List<Object> in = values.stream().map(TestRange::toInput).toList();
                List<Object> outList = values.stream().sorted(Comparator.naturalOrder()).map(TestRange::toExpectedSyntheticSource).toList();
                Object out = outList.size() == 1 ? outList.get(0) : outList;

                return new SyntheticSourceExample(in, out, this::mapping);
            }

            private void mapping(XContentBuilder b) throws IOException {
                b.field("type", rangeType().name);
                if (rarely()) {
                    b.field("index", false);
                }
                if (rarely()) {
                    b.field("store", false);
                }
                if (rangeType() == RangeType.DATE) {
                    b.field("format", DATE_FORMAT);
                }
            }

            @Override
            public List<SyntheticSourceInvalidExample> invalidExample() throws IOException {
                return List.of();
            }
        };
    }

    /**
     * Stores range information as if it was provided by user.
     * Provides an expected value of provided range in synthetic source.
     * @param <T>
     */
    protected class TestRange<T extends Comparable<T>> implements Comparable<TestRange<T>> {
        private final RangeType type;
        private final T from;
        private final T to;
        private final boolean includeFrom;
        private final boolean includeTo;

        private final boolean skipDefaultFrom = randomBoolean();
        private final boolean skipDefaultTo = randomBoolean();

        public TestRange(RangeType type, T from, T to, boolean includeFrom, boolean includeTo) {
            this.type = type;
            this.from = from;
            this.to = to;
            this.includeFrom = includeFrom;
            this.includeTo = includeTo;
        }

        Object toInput() {
            var fromKey = includeFrom ? "gte" : "gt";
            var toKey = includeTo ? "lte" : "lt";

            return (ToXContent) (builder, params) -> {
                builder.startObject();
                if (includeFrom && from == null && skipDefaultFrom) {
                    // skip field entirely since it is equivalent to a default value
                } else {
                    builder.field(fromKey, from);
                }

                if (includeTo && to == null && skipDefaultTo) {
                    // skip field entirely since it is equivalent to a default value
                } else {
                    builder.field(toKey, to);
                }

                return builder.endObject();
            };
        }

        Object toExpectedSyntheticSource() {
            // When ranges are stored, they are always normalized to include both ends.
            // Also, "to" field always comes first.
            Map<String, Object> output = new LinkedHashMap<>();

            if (includeFrom) {
                if (from == null || from == rangeType().minValue()) {
                    output.put("gte", null);
                } else {
                    output.put("gte", from);
                }
            } else {
                var fromWithDefaults = from != null ? from : rangeType().minValue();
                output.put("gte", type.nextUp(fromWithDefaults));
            }

            if (includeTo) {
                if (to == null || to == rangeType().maxValue()) {
                    output.put("lte", null);
                } else {
                    output.put("lte", to);
                }
            } else {
                var toWithDefaults = to != null ? to : rangeType().maxValue();
                output.put("lte", type.nextDown(toWithDefaults));
            }

            return output;
        }

        @Override
        public int compareTo(TestRange<T> o) {
            return Comparator.comparing((TestRange<T> r) -> r.from, Comparator.nullsFirst(Comparator.naturalOrder()))
                // `> a` is converted into `>= a + 1` and so included range end will be smaller in resulting source
                .thenComparing(r -> r.includeFrom, Comparator.reverseOrder())
                .thenComparing(r -> r.to, Comparator.nullsLast(Comparator.naturalOrder()))
                // `< a` is converted into `<= a - 1` and so included range end will be larger in resulting source
                .thenComparing(r -> r.includeTo)
                .compare(this, o);
        }
    }

    protected TestRange<?> randomRangeForSyntheticSourceTest() {
        throw new AssumptionViolatedException("Should only be called for specific range types");
    }

    protected Source getSourceFor(CheckedConsumer<XContentBuilder, IOException> mapping, List<?> inputValues) throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(mapping)).documentMapper();

        CheckedConsumer<XContentBuilder, IOException> input = b -> {
            b.field("field");
            if (inputValues.size() == 1) {
                b.value(inputValues.get(0));
            } else {
                b.startArray();
                for (var range : inputValues) {
                    b.value(range);
                }
                b.endArray();
            }
        };

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            LuceneDocument doc = mapper.parse(source(input)).rootDoc();
            iw.addDocument(doc);
            iw.close();
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                SourceProvider provider = SourceProvider.fromLookup(mapper.mappers(), null, SourceFieldMetrics.NOOP, null);
                Source syntheticSource = provider.getSource(getOnlyLeafReader(reader).getContext(), 0);

                return syntheticSource;
            }
        }
    }

    protected abstract RangeType rangeType();

    /**
     * Generates a two-sided inclusive range in object form. Doc values only keep inclusive bounds and render an unbounded
     * side as {@code null}, so exclusive, one-sided or CIDR inputs legitimately come back from {@code docvalue_fields} in a
     * different form than the {@code fields} API returns them from {@code _source}. Those cases are covered by dedicated tests.
     */
    @Override
    protected final Object generateRandomInputValue(MappedFieldType ft) {
        Tuple<Object, Object> bounds = randomInclusiveBounds();
        Map<String, Object> range = new LinkedHashMap<>();
        range.put(GTE_FIELD.getPreferredName(), bounds.v1());
        range.put(LTE_FIELD.getPreferredName(), bounds.v2());
        return range;
    }

    /**
     * Random {@code from <= to} bounds for {@link #generateRandomInputValue}, neither of which may be the min or max value of the
     * range type, because doc values render those as {@code null}.
     */
    protected abstract Tuple<Object, Object> randomInclusiveBounds();

    /**
     * An object without bounds is indexed as the full range of the type. {@code docvalue_fields} renders both unbounded sides as
     * {@code null}, the same as synthetic source does.
     */
    public final void testFetchUnboundedFromDocValues() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        Map<String, Object> expected = new HashMap<>();
        expected.put("gte", null);
        expected.put("lte", null);
        assertThat(docValueFields(mapperService, Map.of(), null), equalTo(List.of(expected)));
    }

    /**
     * A strict columnar index keeps the ranges of a document in source order with duplicates, in synthetic source and in
     * {@code docvalue_fields}.
     */
    public final void testColumnarKeepsArrayOrder() throws IOException {
        MapperService mapperService = columnarMapperService(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER, fieldMapping(this::minimalMapping));
        List<Object> ranges = twoDifferentRanges(mapperService);
        Object a = ranges.get(0);
        Object b = ranges.get(1);
        DocumentMapper mapper = mapperService.documentMapper();

        String expected = syntheticValues(mapper, b, a, b);
        assertThat(syntheticSource(mapper, doc -> doc.field("field", List.of(b, a, b))), equalTo("{\"field\":" + expected + "}"));

        List<Object> docValues = new ArrayList<>();
        for (Object range : List.of(b, a, b)) {
            docValues.addAll(docValueFields(mapperService, range, null));
        }
        assertThat(docValueFields(mapperService, List.of(b, a, b), null), equalTo(docValues));
    }

    /**
     * A strict columnar index created before {@link IndexVersions#COLUMNAR_RANGE_ARRAY_ORDER} keeps returning the ranges of a
     * document as any other index does: sorted, except for {@code ip_range}, and without duplicates.
     */
    public final void testColumnarBeforeArrayOrderDedupsValues() throws IOException {
        MapperService mapperService = columnarMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER),
            fieldMapping(this::minimalMapping)
        );
        List<Object> ranges = twoDifferentRanges(mapperService);
        Object a = ranges.get(0);
        Object b = ranges.get(1);
        DocumentMapper standard = createSytheticSourceMapperService(fieldMapping(this::minimalMapping)).documentMapper();

        String actual = syntheticSource(mapperService.documentMapper(), doc -> doc.field("field", List.of(b, a, b)));
        assertThat(actual, equalTo(syntheticSource(standard, doc -> doc.field("field", List.of(b, a, b)))));
        List<Object> docValues = docValueFields(mapperService, List.of(b, a, b), null);
        assertThat(docValues, hasSize(2));
        if (rangeType() == RangeType.IP) {
            // ip_range ranges are kept in hash set order, which for two ranges in one bucket is the order they were added in.
            assertThat(docValues, containsInAnyOrder(docValueFields(mapperService, List.of(a, b), null).toArray()));
        } else {
            assertThat(actual, equalTo(syntheticSource(mapperService.documentMapper(), doc -> doc.field("field", List.of(a, b)))));
        }
    }

    /** A range field inside a nested object keeps its order too, although nested mapper contexts don't carry the index mode. */
    public final void testColumnarKeepsArrayOrderInNested() throws IOException {
        MapperService mapperService = columnarMapperService(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER, mapping(b -> {
            b.startObject("nested").field("type", "nested").startObject("properties").startObject("field");
            minimalMapping(b);
            b.endObject().endObject().endObject();
        }));
        List<Object> ranges = twoDifferentRanges(
            columnarMapperService(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER, fieldMapping(this::minimalMapping))
        );
        Object a = ranges.get(0);
        Object b = ranges.get(1);
        DocumentMapper mapper = mapperService.documentMapper();
        String expected = syntheticValues(
            columnarMapperService(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER, fieldMapping(this::minimalMapping)).documentMapper(),
            b,
            a,
            b
        );
        assertThat(
            syntheticSource(mapper, doc -> doc.startArray("nested").startObject().field("field", List.of(b, a, b)).endObject().endArray()),
            equalTo("{\"nested\":{\"field\":" + expected + "}}")
        );
    }

    /**
     * Columnar indices flatten an array of objects into one multi-valued field, which keeps the order of the ranges across the
     * objects.
     */
    public final void testColumnarKeepsArrayOrderAcrossObjects() throws IOException {
        MapperService mapperService = columnarMapperService(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER, mapping(b -> {
            b.startObject("o").startObject("properties").startObject("field");
            minimalMapping(b);
            b.endObject().endObject().endObject();
        }));
        MapperService flat = columnarMapperService(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER, fieldMapping(this::minimalMapping));
        List<Object> ranges = twoDifferentRanges(flat);
        Object a = ranges.get(0);
        Object b = ranges.get(1);
        String expected = syntheticValues(flat.documentMapper(), b, a, b);
        assertThat(syntheticSource(mapperService.documentMapper(), doc -> {
            doc.startArray("o");
            for (Object range : List.of(b, a, b)) {
                doc.startObject().field("field", range).endObject();
            }
            doc.endArray();
        }), equalTo("{\"o.field\":" + expected + "}"));
    }

    protected final MapperService columnarMapperService(IndexVersion version, XContentBuilder mapping) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        return createMapperService(version, settings, mapping);
    }

    /** Two inclusive ranges that {@code docvalue_fields} tells apart, so they are different once indexed. */
    private List<Object> twoDifferentRanges(MapperService mapperService) throws IOException {
        Object a = generateRandomInputValue(null);
        Object b;
        do {
            b = generateRandomInputValue(null);
        } while (docValueFields(mapperService, a, null).equals(docValueFields(mapperService, b, null)));
        return List.of(a, b);
    }

    /** The synthetic source of {@code ranges} as a JSON array, built from the synthetic source of each range on its own. */
    private String syntheticValues(DocumentMapper mapper, Object... ranges) throws IOException {
        List<String> values = new ArrayList<>();
        for (Object range : ranges) {
            String source = syntheticSource(mapper, doc -> doc.field("field", range));
            assertThat(source, startsWith("{\"field\":"));
            values.add(source.substring("{\"field\":".length(), source.length() - 1));
        }
        return "[" + String.join(",", values) + "]";
    }

    /**
     * Fetches the values of {@code field} the way {@code docvalue_fields} does, for a document whose {@code field} is
     * {@code sourceValue}.
     */
    protected final List<Object> docValueFields(MapperService mapperService, Object sourceValue, String format) throws IOException {
        MappedFieldType ft = mapperService.fieldType("field");
        return new ArrayList<>(fetchFromDocValues(mapperService, ft, ft.docValueFormat(format, null), sourceValue));
    }

    @Override
    protected boolean dedupAfterFetch() {
        // all ranges of a document are stored in a set, so duplicates are dropped from doc values
        return true;
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        return List.of();
    }
}
