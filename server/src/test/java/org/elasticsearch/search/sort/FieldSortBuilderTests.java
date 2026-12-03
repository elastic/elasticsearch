/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.sort;

import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.DoublePoint;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FloatPoint;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.sandbox.document.HalfFloatPoint;
import org.apache.lucene.search.NonPruningSortField;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSelector;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.SortedSetSelector;
import org.apache.lucene.search.SortedSetSortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.search.AssertingIndexSearcher;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.IndexFieldData.XFieldComparatorSource;
import org.elasticsearch.index.fielddata.IndexFieldData.XFieldComparatorSource.Nested;
import org.elasticsearch.index.fielddata.IndexNumericFieldData;
import org.elasticsearch.index.fielddata.fieldcomparator.LongValuesComparatorSource;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NestedPathFieldMapper;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.SearchExecutionContextTests;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.MultiValueMode;
import org.elasticsearch.search.SearchSortValuesAndFormats;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

import static org.elasticsearch.search.sort.FieldSortBuilder.getMinMaxOrNull;
import static org.elasticsearch.search.sort.FieldSortBuilder.getPrimaryFieldSortOrNull;
import static org.elasticsearch.search.sort.NestedSortBuilderTests.createRandomNestedSort;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class FieldSortBuilderTests extends AbstractSortTestCase<FieldSortBuilder> {

    /**
     * {@link #provideMappedFieldType(String)} will return a
     */
    private static final String MAPPED_STRING_FIELDNAME = "_stringField";

    @Override
    protected FieldSortBuilder createTestItem() {
        return randomFieldSortBuilder();
    }

    private final List<Object> missingContent = Arrays.asList("_last", "_first", Integer.toString(randomInt()), randomInt());

    public FieldSortBuilder randomFieldSortBuilder() {
        String fieldName = rarely() ? FieldSortBuilder.DOC_FIELD_NAME : randomAlphaOfLengthBetween(1, 10);
        FieldSortBuilder builder = new FieldSortBuilder(fieldName);
        if (randomBoolean()) {
            builder.order(randomFrom(SortOrder.values()));
        }

        if (randomBoolean()) {
            builder.missing(randomFrom(missingContent));
        }

        if (randomBoolean()) {
            builder.unmappedType(randomAlphaOfLengthBetween(1, 10));
        }

        if (randomBoolean()) {
            builder.sortMode(randomFrom(SortMode.values()));
        }
        if (randomBoolean()) {
            builder.setNestedSort(createRandomNestedSort(3));
        }
        if (randomBoolean()) {
            builder.setNumericType(randomFrom(random(), "long", "double"));
        }
        if (fieldName.equals("custom_date") && randomBoolean()) {
            builder.setFormat(randomFrom("yyyy-MM-dd", "yyyy/MM/dd"));
        }
        return builder;
    }

    @Override
    protected FieldSortBuilder mutate(FieldSortBuilder original) throws IOException {
        FieldSortBuilder mutated = new FieldSortBuilder(original);
        int parameter = randomIntBetween(0, 6);
        switch (parameter) {
            case 0 -> mutated.setNestedSort(
                randomValueOtherThan(original.getNestedSort(), () -> NestedSortBuilderTests.createRandomNestedSort(3))
            );
            case 1 -> mutated.sortMode(randomValueOtherThan(original.sortMode(), () -> randomFrom(SortMode.values())));
            case 2 -> mutated.unmappedType(randomValueOtherThan(original.unmappedType(), () -> randomAlphaOfLengthBetween(1, 10)));
            case 3 -> mutated.missing(randomValueOtherThan(original.missing(), () -> randomFrom(missingContent)));
            case 4 -> mutated.order(randomValueOtherThan(original.order(), () -> randomFrom(SortOrder.values())));
            case 5 -> mutated.setNumericType(randomValueOtherThan(original.getNumericType(), () -> randomFrom("long", "double")));
            case 6 -> mutated.setFormat(randomValueOtherThan(original.getFormat(), () -> randomFrom("yyyy-MM-dd", "yyyy/MM/dd")));
            default -> throw new IllegalStateException("Unsupported mutation.");
        }
        return mutated;
    }

    @Override
    protected void sortFieldAssertions(FieldSortBuilder builder, SortField sortField, DocValueFormat format) throws IOException {
        SortField.Type expectedType;
        if (builder.getFieldName().equals(FieldSortBuilder.DOC_FIELD_NAME)) {
            expectedType = SortField.Type.DOC;
        } else if (builder.getFieldName().equals(FieldSortBuilder.SHARD_DOC_FIELD_NAME)) {
            expectedType = SortField.Type.LONG;
        } else {
            expectedType = SortField.Type.CUSTOM;
        }
        assertEquals(expectedType, sortField.getType());
        assertEquals(builder.order() == SortOrder.ASC ? false : true, sortField.getReverse());
        if (expectedType == SortField.Type.CUSTOM) {
            assertEquals(builder.getFieldName(), sortField.getField());
        }
        assertEquals(DocValueFormat.RAW, format);
    }

    /**
     * Test that missing values get transferred correctly to the SortField
     */
    public void testBuildSortFieldDoubleMissingValue() throws IOException {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();
        FieldSortBuilder fieldSortBuilder = new FieldSortBuilder("value").missing("_first");
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Double.NEGATIVE_INFINITY);

        fieldSortBuilder = new FieldSortBuilder("value").missing("_last");
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Double.POSITIVE_INFINITY);

        Double randomDouble = randomDouble();
        fieldSortBuilder = new FieldSortBuilder("value").missing(randomDouble);
        assertMissingValue(fieldSortBuilder, searchExecutionContext, randomDouble);

        fieldSortBuilder = new FieldSortBuilder("value").missing(randomDouble.toString());
        assertMissingValue(fieldSortBuilder, searchExecutionContext, randomDouble);
    }

    public void testBuildSortFieldIntegerMissingValue() throws IOException {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();
        String fieldName = "custom-integer";
        FieldSortBuilder fieldSortBuilder = new FieldSortBuilder(fieldName).missing("_first");
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Integer.MIN_VALUE);

        fieldSortBuilder = new FieldSortBuilder(fieldName).missing("_last");
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Integer.MAX_VALUE);

        Integer randomInt = randomInt();
        fieldSortBuilder = new FieldSortBuilder(fieldName).missing(randomInt);
        assertMissingValue(fieldSortBuilder, searchExecutionContext, randomInt);

        fieldSortBuilder = new FieldSortBuilder(fieldName).missing(randomInt.toString());
        assertMissingValue(fieldSortBuilder, searchExecutionContext, randomInt);
    }

    public void testBuildSortFieldShortMissingValue() throws IOException {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();
        String fieldName = "custom-short";
        FieldSortBuilder fieldSortBuilder = new FieldSortBuilder(fieldName).missing("_first");
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Integer.MIN_VALUE);

        fieldSortBuilder = new FieldSortBuilder(fieldName).missing("_last");
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Integer.MAX_VALUE);

        Integer randomInt = randomInt();
        fieldSortBuilder = new FieldSortBuilder(fieldName).missing(randomInt);
        assertMissingValue(fieldSortBuilder, searchExecutionContext, randomInt);

        fieldSortBuilder = new FieldSortBuilder(fieldName).missing(randomInt.toString());
        assertMissingValue(fieldSortBuilder, searchExecutionContext, randomInt);
    }

    public void testBuildSortFieldByteMissingValue() throws IOException {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();
        String fieldName = "custom-byte";
        FieldSortBuilder fieldSortBuilder = new FieldSortBuilder(fieldName).missing("_first");
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Integer.MIN_VALUE);

        fieldSortBuilder = new FieldSortBuilder(fieldName).missing("_last");
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Integer.MAX_VALUE);

        Byte randomByte = randomByte();
        fieldSortBuilder = new FieldSortBuilder(fieldName).missing(randomByte);
        assertMissingValue(fieldSortBuilder, searchExecutionContext, (int) randomByte);

        fieldSortBuilder = new FieldSortBuilder(fieldName).missing(randomByte.toString());
        assertMissingValue(fieldSortBuilder, searchExecutionContext, (int) randomByte);
    }

    private static void assertMissingValue(FieldSortBuilder fsb, SearchExecutionContext ctx, Object missingValue) throws IOException {
        SortField sortField = fsb.build(ctx).field();
        assertThat(sortField.getComparatorSource(), instanceOf(XFieldComparatorSource.class));
        XFieldComparatorSource xFieldComparatorSource = (XFieldComparatorSource) sortField.getComparatorSource();
        assertEquals(xFieldComparatorSource.missingObject(fsb.missing(), fsb.order() == SortOrder.DESC), missingValue);
    }

    /**
     * Test that the sort builder order gets transferred correctly to the SortField
     */
    public void testBuildSortFieldOrder() throws IOException {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();
        FieldSortBuilder fieldSortBuilder = new FieldSortBuilder("value");
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Double.POSITIVE_INFINITY);

        fieldSortBuilder = new FieldSortBuilder("value").order(SortOrder.ASC);
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Double.POSITIVE_INFINITY);

        fieldSortBuilder = new FieldSortBuilder("value").order(SortOrder.DESC);
        assertMissingValue(fieldSortBuilder, searchExecutionContext, Double.NEGATIVE_INFINITY);
    }

    /**
     * Test that the sort builder mode gets transferred correctly to the SortField
     */
    public void testMultiValueMode() throws IOException {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();

        FieldSortBuilder sortBuilder = new FieldSortBuilder("value").sortMode(SortMode.MIN);
        SortField sortField = sortBuilder.build(searchExecutionContext).field();
        assertMode(sortField, MultiValueMode.MIN);

        sortBuilder = new FieldSortBuilder("value").sortMode(SortMode.MAX);
        sortField = sortBuilder.build(searchExecutionContext).field();
        assertMode(sortField, MultiValueMode.MAX);

        sortBuilder = new FieldSortBuilder("value").sortMode(SortMode.SUM);
        sortField = sortBuilder.build(searchExecutionContext).field();
        assertMode(sortField, MultiValueMode.SUM);

        sortBuilder = new FieldSortBuilder("value").sortMode(SortMode.AVG);
        sortField = sortBuilder.build(searchExecutionContext).field();
        assertMode(sortField, MultiValueMode.AVG);

        sortBuilder = new FieldSortBuilder("value").sortMode(SortMode.MEDIAN);
        sortField = sortBuilder.build(searchExecutionContext).field();
        assertMode(sortField, MultiValueMode.MEDIAN);

        // sort mode should also be set by build() implicitly to MIN or MAX if not set explicitly on builder
        sortBuilder = new FieldSortBuilder("value");
        sortField = sortBuilder.build(searchExecutionContext).field();
        assertMode(sortField, MultiValueMode.MIN);

        sortBuilder = new FieldSortBuilder("value").order(SortOrder.DESC);
        sortField = sortBuilder.build(searchExecutionContext).field();
        assertMode(sortField, MultiValueMode.MAX);
    }

    private static void assertMode(SortField sortField, MultiValueMode mode) {
        assertThat(sortField.getComparatorSource(), instanceOf(XFieldComparatorSource.class));
        XFieldComparatorSource xFieldComparatorSource = (XFieldComparatorSource) sortField.getComparatorSource();
        assertEquals(mode, xFieldComparatorSource.sortMode());
    }

    /**
     * Test that the sort builder nested object gets created in the SortField
     */
    public void testBuildNested() throws IOException {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();

        FieldSortBuilder sortBuilder = new FieldSortBuilder("fieldName").setNestedSort(
            new NestedSortBuilder("path").setFilter(QueryBuilders.termQuery(MAPPED_STRING_FIELDNAME, "value"))
        );
        SortField sortField = sortBuilder.build(searchExecutionContext).field();
        assertThat(sortField.getComparatorSource(), instanceOf(XFieldComparatorSource.class));
        XFieldComparatorSource comparatorSource = (XFieldComparatorSource) sortField.getComparatorSource();
        Nested nested = comparatorSource.nested();
        assertNotNull(nested);
        assertEquals(new TermQuery(new Term(MAPPED_STRING_FIELDNAME, "value")), nested.getInnerQuery());

        NestedSortBuilder nestedSort = new NestedSortBuilder("path");
        sortBuilder = new FieldSortBuilder("fieldName").setNestedSort(nestedSort);
        sortField = sortBuilder.build(searchExecutionContext).field();
        assertThat(sortField.getComparatorSource(), instanceOf(XFieldComparatorSource.class));
        comparatorSource = (XFieldComparatorSource) sortField.getComparatorSource();
        nested = comparatorSource.nested();
        assertNotNull(nested);
        assertEquals(new TermQuery(new Term(NestedPathFieldMapper.NAME, "path")), nested.getInnerQuery());

        nestedSort.setFilter(QueryBuilders.termQuery(MAPPED_STRING_FIELDNAME, "value"));
        sortBuilder = new FieldSortBuilder("fieldName").setNestedSort(nestedSort);
        sortField = sortBuilder.build(searchExecutionContext).field();
        assertThat(sortField.getComparatorSource(), instanceOf(XFieldComparatorSource.class));
        comparatorSource = (XFieldComparatorSource) sortField.getComparatorSource();
        nested = comparatorSource.nested();
        assertNotNull(nested);
        assertEquals(new TermQuery(new Term(MAPPED_STRING_FIELDNAME, "value")), nested.getInnerQuery());
    }

    public void testUnknownOptionFails() throws IOException {
        String json = """
            { "post_date" : {"reverse" : true} },
            """;

        try (XContentParser parser = createParser(JsonXContent.jsonXContent, json)) {
            // need to skip until parser is located on second START_OBJECT
            parser.nextToken();
            parser.nextToken();
            parser.nextToken();

            XContentParseException e = expectThrows(XContentParseException.class, () -> FieldSortBuilder.fromXContent(parser, ""));
            assertEquals("[1:18] [field_sort] unknown field [reverse]", e.getMessage());
        }
    }

    public void testShardDocSort() throws IOException {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();

        boolean reverse = randomBoolean();
        FieldSortBuilder sortBuilder = new FieldSortBuilder(FieldSortBuilder.SHARD_DOC_FIELD_NAME).order(
            reverse ? SortOrder.DESC : SortOrder.ASC
        );
        SortFieldAndFormat sortAndFormat = sortBuilder.build(searchExecutionContext);
        assertThat(sortAndFormat.field().getClass(), equalTo(ShardDocSortField.class));
        ShardDocSortField sortField = (ShardDocSortField) sortAndFormat.field();
        assertThat(sortField.getShardRequestIndex(), equalTo(searchExecutionContext.getShardRequestIndex()));
        assertThat(sortField.getReverse(), equalTo(reverse));
        assertThat(sortAndFormat.format(), equalTo(DocValueFormat.RAW));
    }

    /**
     * The coordinating node tells the placeholder sort fields of unmapped fields apart from the sort fields of mapped fields by their
     * field name (see {@link SortFieldValidation}), so it must be the name of the anonymous field type, also once sent over the wire.
     */
    public void testUnmappedTypeSortFieldIsNamedAfterTheAnonymousFieldType() throws IOException {
        // a context with a real mapper service, the mock one can't build the anonymous field type
        SearchExecutionContext context = SearchExecutionContextTests.createSearchExecutionContext("uuid", null);
        SortOrder order = randomFrom(SortOrder.values());

        SortField sortField = new FieldSortBuilder("unmapped").unmappedType("keyword").order(order).build(context).field();
        assertThat(sortField.getField(), equalTo(SearchExecutionContext.ANONYMOUS_FIELD_NAME));

        SortField mergeSortField = Lucene.rewriteMergeSortField(sortField);
        assertThat(mergeSortField.getField(), equalTo(SearchExecutionContext.ANONYMOUS_FIELD_NAME));
        assertThat(mergeSortField.getType(), equalTo(SortField.Type.STRING));
        assertThat(mergeSortField.getMissingValue(), equalTo(order == SortOrder.ASC ? SortField.STRING_LAST : SortField.STRING_FIRST));

        SortField numericSortField = new FieldSortBuilder("unmapped").unmappedType("long").build(context).field();
        assertThat(numericSortField.getField(), equalTo(SearchExecutionContext.ANONYMOUS_FIELD_NAME));
    }

    public void testFormatDateTime() throws Exception {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();

        SortFieldAndFormat sortAndFormat = SortBuilders.fieldSort("custom-date").build(searchExecutionContext);
        assertThat(sortAndFormat.format().formatSortValue(1615580798601L), equalTo(1615580798601L));

        sortAndFormat = SortBuilders.fieldSort("custom-date").setFormat("yyyy-MM-dd").build(searchExecutionContext);
        assertThat(sortAndFormat.format().formatSortValue(1615580798601L), equalTo("2021-03-12"));

        sortAndFormat = SortBuilders.fieldSort("custom-date").setFormat("epoch_millis").build(searchExecutionContext);
        assertThat(sortAndFormat.format().formatSortValue(1615580798601L), equalTo("1615580798601"));

        sortAndFormat = SortBuilders.fieldSort("custom-date").setFormat("yyyy/MM/dd HH:mm:ss").build(searchExecutionContext);
        assertThat(sortAndFormat.format().formatSortValue(1615580798601L), equalTo("2021/03/12 20:26:38"));
    }

    public void testInvalidFormat() {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();
        IllegalArgumentException error = expectThrows(
            IllegalArgumentException.class,
            () -> SortBuilders.fieldSort("custom-keyword").setFormat("yyyy/MM/dd HH:mm:ss").build(searchExecutionContext)
        );
        assertThat(error.getMessage(), equalTo("Field [custom-keyword] of type [keyword] does not support custom formats"));
    }

    @Override
    protected MappedFieldType provideMappedFieldType(String name) {
        if (name.equals(MAPPED_STRING_FIELDNAME)) {
            return new KeywordFieldMapper.KeywordFieldType(name);
        } else if (name.startsWith("custom-")) {
            final MappedFieldType fieldType;
            if (name.startsWith("custom-keyword")) {
                fieldType = new KeywordFieldMapper.KeywordFieldType(name);
            } else if (name.startsWith("custom-date-nanos-skipper")) {
                fieldType = new DateFieldMapper.DateFieldType(
                    name,
                    IndexType.skippers(),
                    false,
                    DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER,
                    DateFieldMapper.Resolution.NANOSECONDS,
                    null,
                    null,
                    Collections.emptyMap()
                );
            } else if (name.startsWith("custom-date-skipper")) {
                fieldType = new DateFieldMapper.DateFieldType(
                    name,
                    IndexType.skippers(),
                    false,
                    DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER,
                    DateFieldMapper.Resolution.MILLISECONDS,
                    null,
                    null,
                    Collections.emptyMap()
                );
            } else if (name.startsWith("custom-date")) {
                fieldType = new DateFieldMapper.DateFieldType(name);
            } else {
                String[] parts = name.split("-");
                String type = parts[1];
                if (type.equals("INT")) {
                    type = "integer";
                }
                NumberFieldMapper.NumberType numberType = NumberFieldMapper.NumberType.valueOf(type.toUpperCase(Locale.ENGLISH));
                if (parts.length > 2 && parts[2].equals("skipper")) {
                    fieldType = new NumberFieldMapper.NumberFieldType(
                        name,
                        numberType,
                        IndexType.skippers(),
                        false,
                        true,
                        null,
                        Collections.emptyMap(),
                        null,
                        false,
                        null,
                        null,
                        false,
                        false,
                        false,
                        false
                    );
                } else {
                    fieldType = new NumberFieldMapper.NumberFieldType(name, numberType);
                }
            }
            return fieldType;
        } else {
            return super.provideMappedFieldType(name);
        }
    }

    /**
     * Test that MIN, MAX mode work on non-numeric fields, but other modes throw exception
     */
    public void testModeNonNumericField() throws IOException {
        SearchExecutionContext searchExecutionContext = createMockSearchExecutionContext();

        FieldSortBuilder sortBuilder = new FieldSortBuilder(MAPPED_STRING_FIELDNAME).sortMode(SortMode.MIN);
        SortField sortField = sortBuilder.build(searchExecutionContext).field();
        assertThat(sortField, instanceOf(SortedSetSortField.class));
        assertEquals(SortedSetSelector.Type.MIN, ((SortedSetSortField) sortField).getSelector());

        sortBuilder = new FieldSortBuilder(MAPPED_STRING_FIELDNAME).sortMode(SortMode.MAX);
        sortField = sortBuilder.build(searchExecutionContext).field();
        assertThat(sortField, instanceOf(SortedSetSortField.class));
        assertEquals(SortedSetSelector.Type.MAX, ((SortedSetSortField) sortField).getSelector());

        String expectedError = "we only support AVG, MEDIAN and SUM on number based fields";
        QueryShardException e = expectThrows(
            QueryShardException.class,
            () -> new FieldSortBuilder(MAPPED_STRING_FIELDNAME).sortMode(SortMode.AVG).build(searchExecutionContext)
        );
        assertEquals(expectedError, e.getMessage());

        e = expectThrows(
            QueryShardException.class,
            () -> new FieldSortBuilder(MAPPED_STRING_FIELDNAME).sortMode(SortMode.SUM).build(searchExecutionContext)
        );
        assertEquals(expectedError, e.getMessage());

        e = expectThrows(
            QueryShardException.class,
            () -> new FieldSortBuilder(MAPPED_STRING_FIELDNAME).sortMode(SortMode.MEDIAN).build(searchExecutionContext)
        );
        assertEquals(expectedError, e.getMessage());
    }

    /**
     * Test the nested Filter gets rewritten
     */
    public void testNestedRewrites() throws IOException {
        FieldSortBuilder sortBuilder = new FieldSortBuilder(MAPPED_STRING_FIELDNAME);
        RangeQueryBuilder rangeQuery = new RangeQueryBuilder("fieldName") {
            @Override
            public QueryBuilder doSearchRewrite(SearchExecutionContext context) {
                return new MatchNoneQueryBuilder();
            }
        };
        NestedSortBuilder nestedSort = new NestedSortBuilder("path");
        nestedSort.setFilter(rangeQuery);
        sortBuilder.setNestedSort(nestedSort);
        FieldSortBuilder rewritten = sortBuilder.rewrite(createMockSearchExecutionContext());
        assertNotSame(rangeQuery, rewritten.getNestedSort().getFilter());
    }

    /**
     * Test the nested sort gets rewritten
     */
    public void testNestedSortRewrites() throws IOException {
        FieldSortBuilder sortBuilder = new FieldSortBuilder(MAPPED_STRING_FIELDNAME);
        RangeQueryBuilder rangeQuery = new RangeQueryBuilder("fieldName") {
            @Override
            public QueryBuilder doSearchRewrite(SearchExecutionContext context) {
                return new MatchNoneQueryBuilder();
            }
        };
        sortBuilder.setNestedSort(new NestedSortBuilder("path").setFilter(rangeQuery));
        FieldSortBuilder rewritten = sortBuilder.rewrite(createMockSearchExecutionContext());
        assertNotSame(rangeQuery, rewritten.getNestedSort().getFilter());
    }

    public void testGetPrimaryFieldSort() {
        assertNull(getPrimaryFieldSortOrNull(null));
        assertNull(getPrimaryFieldSortOrNull(new SearchSourceBuilder()));
        assertNull(getPrimaryFieldSortOrNull(new SearchSourceBuilder().sort(SortBuilders.scoreSort())));
        FieldSortBuilder sortBuilder = new FieldSortBuilder(MAPPED_STRING_FIELDNAME);
        assertEquals(sortBuilder, getPrimaryFieldSortOrNull(new SearchSourceBuilder().sort(sortBuilder)));
        assertNull(getPrimaryFieldSortOrNull(new SearchSourceBuilder().sort(SortBuilders.scoreSort()).sort(sortBuilder)));
        assertNull(
            getPrimaryFieldSortOrNull(new SearchSourceBuilder().sort(SortBuilders.geoDistanceSort("field", 0d, 0d)).sort(sortBuilder))
        );
    }

    public void testGetMaxNumericSortValue() throws IOException {
        SearchExecutionContext context = createMockSearchExecutionContext();
        for (NumberFieldMapper.NumberType numberType : NumberFieldMapper.NumberType.values()) {
            String fieldName = "custom-" + numberType.numericType();
            assertNull(getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName)));
            assertNull(getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName + "-ni")));

            try (Directory dir = newDirectory()) {
                int numDocs = randomIntBetween(10, 30);
                @SuppressWarnings("rawtypes")
                final Comparable<?>[] values = new Comparable[numDocs];
                try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                    for (int i = 0; i < numDocs; i++) {
                        Document doc = new Document();
                        switch (numberType) {
                            case LONG -> {
                                long v1 = randomLong();
                                values[i] = v1;
                                doc.add(new LongPoint(fieldName, v1));
                            }
                            case INTEGER -> {
                                int v2 = randomInt();
                                values[i] = v2;
                                doc.add(new IntPoint(fieldName, v2));
                            }
                            case DOUBLE -> {
                                double v3 = randomDouble();
                                values[i] = v3;
                                doc.add(new DoublePoint(fieldName, v3));
                            }
                            case FLOAT -> {
                                float v4 = randomFloat();
                                values[i] = v4;
                                doc.add(new FloatPoint(fieldName, v4));
                            }
                            case HALF_FLOAT -> {
                                float v5 = randomFloat();
                                values[i] = (double) v5;
                                doc.add(new HalfFloatPoint(fieldName, v5));
                            }
                            case BYTE -> {
                                byte v6 = randomByte();
                                values[i] = (int) v6;
                                doc.add(new IntPoint(fieldName, v6));
                            }
                            case SHORT -> {
                                short v7 = randomShort();
                                values[i] = (int) v7;
                                doc.add(new IntPoint(fieldName, v7));
                            }
                            default -> throw new AssertionError("unknown type " + numberType);
                        }
                        writer.addDocument(doc);
                    }
                    Arrays.sort(values);
                    try (DirectoryReader reader = writer.getReader()) {
                        SearchExecutionContext newContext = createMockSearchExecutionContext(new AssertingIndexSearcher(random(), reader));
                        if (numberType == NumberFieldMapper.NumberType.HALF_FLOAT) {
                            assertNull(getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName + "-ni")));
                            assertNull(getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)));
                        } else {
                            assertNull(getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName + "-ni")));
                            assertEquals(values[numDocs - 1], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMax());
                            assertEquals(values[0], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMin());
                        }
                    }
                }
            }
        }
    }

    public void testGetMaxNumericDateValue() throws IOException {
        SearchExecutionContext context = createMockSearchExecutionContext();
        String fieldName = "custom-date";
        assertNull(getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName)));
        assertNull(getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName + "-ni")));
        try (Directory dir = newDirectory()) {
            int numDocs = randomIntBetween(10, 30);
            final long[] values = new long[numDocs];
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    values[i] = randomNonNegativeLong();
                    doc.add(new LongPoint(fieldName, values[i]));
                    writer.addDocument(doc);
                }
                Arrays.sort(values);
                try (DirectoryReader reader = writer.getReader()) {
                    SearchExecutionContext newContext = createMockSearchExecutionContext(new AssertingIndexSearcher(random(), reader));
                    assertEquals(values[numDocs - 1], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMax());
                    assertEquals(values[0], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMin());
                }
            }
        }
    }

    public void testGetMaxNumericDateValueWithSkipper() throws IOException {
        SearchExecutionContext context = createMockSearchExecutionContext();
        String fieldName = "custom-date-skipper";
        assertNull(getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName)));
        try (Directory dir = newDirectory()) {
            int numDocs = randomIntBetween(10, 30);
            final long[] values = new long[numDocs];
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    values[i] = randomNonNegativeLong();
                    doc.add(SortedNumericDocValuesField.indexedField(fieldName, values[i]));
                    writer.addDocument(doc);
                }
                Arrays.sort(values);
                try (DirectoryReader reader = writer.getReader()) {
                    SearchExecutionContext newContext = createMockSearchExecutionContext(new AssertingIndexSearcher(random(), reader));
                    assertEquals(values[numDocs - 1], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMax());
                    assertEquals(values[0], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMin());
                }
            }
        }
    }

    public void testGetMaxNumericDateNanosValueWithSkipper() throws IOException {
        SearchExecutionContext context = createMockSearchExecutionContext();
        String fieldName = "custom-date-nanos-skipper";
        assertNull(getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName)));
        try (Directory dir = newDirectory()) {
            int numDocs = randomIntBetween(10, 30);
            final long[] values = new long[numDocs];
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    values[i] = randomNonNegativeLong();
                    doc.add(SortedNumericDocValuesField.indexedField(fieldName, values[i]));
                    writer.addDocument(doc);
                }
                Arrays.sort(values);
                try (DirectoryReader reader = writer.getReader()) {
                    SearchExecutionContext newContext = createMockSearchExecutionContext(new AssertingIndexSearcher(random(), reader));
                    assertEquals(values[numDocs - 1], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMax());
                    assertEquals(values[0], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMin());
                }
            }
        }
    }

    public void testGetMaxNumericSortValueWithSkipper() throws IOException {
        SearchExecutionContext context = createMockSearchExecutionContext();
        for (NumberFieldMapper.NumberType numberType : List.of(
            NumberFieldMapper.NumberType.LONG,
            NumberFieldMapper.NumberType.INTEGER,
            NumberFieldMapper.NumberType.DOUBLE,
            NumberFieldMapper.NumberType.FLOAT
        )) {
            String fieldName = "custom-" + numberType.numericType() + "-skipper";
            assertNull(getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName)));

            try (Directory dir = newDirectory()) {
                int numDocs = randomIntBetween(10, 30);
                @SuppressWarnings("rawtypes")
                final Comparable<?>[] values = new Comparable[numDocs];
                try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                    for (int i = 0; i < numDocs; i++) {
                        Document doc = new Document();
                        switch (numberType) {
                            case LONG -> {
                                long v = randomLong();
                                values[i] = v;
                                doc.add(SortedNumericDocValuesField.indexedField(fieldName, v));
                            }
                            case INTEGER -> {
                                int v = randomInt();
                                values[i] = v;
                                doc.add(SortedNumericDocValuesField.indexedField(fieldName, v));
                            }
                            case DOUBLE -> {
                                double v = randomDoubleBetween(-1e18, 1e18, true);
                                values[i] = v;
                                doc.add(SortedNumericDocValuesField.indexedField(fieldName, NumericUtils.doubleToSortableLong(v)));
                            }
                            case FLOAT -> {
                                float v = (float) randomDoubleBetween(-1e6, 1e6, true);
                                values[i] = v;
                                doc.add(SortedNumericDocValuesField.indexedField(fieldName, NumericUtils.floatToSortableInt(v)));
                            }
                            default -> throw new AssertionError("unexpected type " + numberType);
                        }
                        writer.addDocument(doc);
                    }
                    Arrays.sort(values);
                    try (DirectoryReader reader = writer.getReader()) {
                        SearchExecutionContext newContext = createMockSearchExecutionContext(new AssertingIndexSearcher(random(), reader));
                        assertEquals(values[numDocs - 1], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMax());
                        assertEquals(values[0], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMin());
                    }
                }
            }
        }
    }

    /** The skipper holds values encoded for the field's type, whatever type {@code numeric_type} makes the sort. */
    public void testNumericTypeWithSkipper() throws IOException {
        for (NumberFieldMapper.NumberType numberType : NumberFieldMapper.NumberType.values()) {
            String fieldName = "custom-" + numberType.typeName() + "-skipper";
            try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
                // Every type stores these values exactly
                for (int value : new int[] { -3, 42 }) {
                    Document doc = new Document();
                    doc.add(SortedNumericDocValuesField.indexedField(fieldName, numberType.toSortableLong(value)));
                    writer.addDocument(doc);
                }
                try (DirectoryReader reader = writer.getReader()) {
                    SearchExecutionContext context = createMockSearchExecutionContext(new AssertingIndexSearcher(random(), reader));
                    MinAndMax<?> bounds = getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName));
                    if (numberType == NumberFieldMapper.NumberType.HALF_FLOAT) {
                        assertNull("the half_float comparator has a custom sort type", bounds);
                    } else {
                        assertEquals(numberType.typeName(), -3.0, ((Number) bounds.getMin()).doubleValue(), 0.0);
                        assertEquals(numberType.typeName(), 42.0, ((Number) bounds.getMax()).doubleValue(), 0.0);
                    }
                    MinAndMax<?> doubles = getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName).setNumericType("double"));
                    assertEquals(numberType.typeName(), -3.0, doubles.getMin());
                    assertEquals(numberType.typeName(), 42.0, doubles.getMax());
                    MinAndMax<?> longs = getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName).setNumericType("long"));
                    assertEquals(numberType.typeName(), -3L, longs.getMin());
                    assertEquals(numberType.typeName(), 42L, longs.getMax());
                }
            }
        }
    }

    public void testGetMaxKeywordValue() throws IOException {
        SearchExecutionContext context = createMockSearchExecutionContext();
        String fieldName = "custom-keyword";
        assertNull(getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName)));
        assertNull(getMinMaxOrNull(context, SortBuilders.fieldSort(fieldName + "-ni")));
        try (Directory dir = newDirectory()) {
            int numDocs = randomIntBetween(10, 30);
            final BytesRef[] values = new BytesRef[numDocs];
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir, new KeywordAnalyzer())) {
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    values[i] = new BytesRef(randomAlphaOfLengthBetween(5, 10));
                    doc.add(new TextField(fieldName, values[i].utf8ToString(), Field.Store.NO));
                    writer.addDocument(doc);
                }
                Arrays.sort(values);
                try (DirectoryReader reader = writer.getReader()) {
                    SearchExecutionContext newContext = createMockSearchExecutionContext(new AssertingIndexSearcher(random(), reader));
                    assertEquals(values[numDocs - 1], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMax());
                    assertEquals(values[0], getMinMaxOrNull(newContext, SortBuilders.fieldSort(fieldName)).getMin());
                }
            }
        }
    }

    public void testIsBottomSortShardDisjointWithMultiValuedSumSort() throws Exception {
        try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir, new KeywordAnalyzer())) {
            Document doc = new Document();
            for (long value : new long[] { 600, 700 }) {
                doc.add(new LongPoint("custom-date", value));
                doc.add(new SortedNumericDocValuesField("custom-date", value));
            }
            writer.addDocument(doc);
            try (DirectoryReader reader = writer.getReader()) {
                SearchExecutionContext context = createMockSearchExecutionContext(newSearcher(reader));
                DocValueFormat[] dateValueFormat = new DocValueFormat[] { context.getFieldType("custom-date").docValueFormat(null, null) };
                SearchSortValuesAndFormats bottom = new SearchSortValuesAndFormats(new Object[] { 1000L }, dateValueFormat);

                FieldSortBuilder maxSort = SortBuilders.fieldSort("custom-date").order(SortOrder.DESC);
                assertTrue(maxSort.isBottomSortShardDisjoint(context, bottom));

                FieldSortBuilder sumSort = SortBuilders.fieldSort("custom-date").order(SortOrder.DESC).sortMode(SortMode.SUM);
                assertFalse(sumSort.canRewriteToMatchNone());
                assertFalse(sumSort.isBottomSortShardDisjoint(context, bottom));

                FieldSortBuilder avgSort = SortBuilders.fieldSort("custom-date").order(SortOrder.DESC).sortMode(SortMode.AVG);
                assertTrue(avgSort.isBottomSortShardDisjoint(context, bottom));
            }
        }
    }

    public void testIsBottomSortShardDisjoint() throws Exception {
        try (Directory dir = newDirectory()) {
            int numDocs = randomIntBetween(5, 10);
            long maxValue = -1;
            long minValue = Integer.MAX_VALUE;
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), dir, new KeywordAnalyzer())) {
                FieldSortBuilder fieldSort = SortBuilders.fieldSort("custom-date");
                try (DirectoryReader reader = writer.getReader()) {
                    SearchExecutionContext context = createMockSearchExecutionContext(newSearcher(reader));
                    DocValueFormat[] dateValueFormat = new DocValueFormat[] {
                        context.getFieldType("custom-date").docValueFormat(null, null) };
                    assertTrue(
                        fieldSort.isBottomSortShardDisjoint(context, new SearchSortValuesAndFormats(new Object[] { 0L }, dateValueFormat))
                    );
                }
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    long value = randomLongBetween(1, Integer.MAX_VALUE);
                    doc.add(new LongPoint("custom-date", value));
                    doc.add(new SortedNumericDocValuesField("custom-date", value));
                    writer.addDocument(doc);
                    maxValue = Math.max(maxValue, value);
                    minValue = Math.min(minValue, value);
                }
                try (DirectoryReader reader = writer.getReader()) {
                    SearchExecutionContext context = createMockSearchExecutionContext(newSearcher(reader));
                    DocValueFormat[] dateValueFormat = new DocValueFormat[] {
                        context.getFieldType("custom-date").docValueFormat(null, null) };
                    assertFalse(fieldSort.isBottomSortShardDisjoint(context, null));
                    assertFalse(
                        fieldSort.isBottomSortShardDisjoint(
                            context,
                            new SearchSortValuesAndFormats(new Object[] { minValue }, dateValueFormat)
                        )
                    );
                    assertTrue(
                        fieldSort.isBottomSortShardDisjoint(
                            context,
                            new SearchSortValuesAndFormats(new Object[] { minValue - 1 }, dateValueFormat)
                        )
                    );
                    assertFalse(
                        fieldSort.isBottomSortShardDisjoint(
                            context,
                            new SearchSortValuesAndFormats(new Object[] { minValue + 1 }, dateValueFormat)
                        )
                    );
                    fieldSort.order(SortOrder.DESC);
                    assertTrue(
                        fieldSort.isBottomSortShardDisjoint(
                            context,
                            new SearchSortValuesAndFormats(new Object[] { maxValue + 1 }, dateValueFormat)
                        )
                    );
                    assertFalse(
                        fieldSort.isBottomSortShardDisjoint(
                            context,
                            new SearchSortValuesAndFormats(new Object[] { maxValue }, dateValueFormat)
                        )
                    );
                    assertFalse(
                        fieldSort.isBottomSortShardDisjoint(
                            context,
                            new SearchSortValuesAndFormats(new Object[] { minValue }, dateValueFormat)
                        )
                    );
                    fieldSort.setNestedSort(new NestedSortBuilder("empty"));
                    assertFalse(
                        fieldSort.isBottomSortShardDisjoint(
                            context,
                            new SearchSortValuesAndFormats(new Object[] { minValue - 1 }, dateValueFormat)
                        )
                    );
                    fieldSort.setNestedSort(null);
                    fieldSort.missing("100");
                    assertFalse(
                        fieldSort.isBottomSortShardDisjoint(
                            context,
                            new SearchSortValuesAndFormats(new Object[] { maxValue + 1 }, dateValueFormat)
                        )
                    );
                }
            }
        }
    }

    @Override
    protected FieldSortBuilder fromXContent(XContentParser parser, String fieldName) throws IOException {
        return FieldSortBuilder.fromXContent(parser, fieldName);
    }

    public void testIntRewritesToLong() throws IOException {
        assertIntegerSortRewrite(
            IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.INDEX_INT_SORT_INT_TYPE_8_19),
            SortField.Type.LONG
        );
        assertIntegerSortRewrite(
            IndexVersionUtils.randomVersionBetween(
                IndexVersions.INDEX_INT_SORT_INT_TYPE_8_19,
                IndexVersionUtils.getPreviousVersion(IndexVersions.UPGRADE_TO_LUCENE_10_0_0)
            ),
            SortField.Type.INT
        );
        assertIntegerSortRewrite(
            IndexVersionUtils.randomVersionBetween(
                IndexVersions.UPGRADE_TO_LUCENE_10_0_0,
                IndexVersionUtils.getPreviousVersion(IndexVersions.INDEX_INT_SORT_INT_TYPE)
            ),
            SortField.Type.LONG
        );
        assertIntegerSortRewrite(
            IndexVersionUtils.randomVersionBetween(IndexVersions.INDEX_INT_SORT_INT_TYPE, IndexVersion.current()),
            SortField.Type.INT
        );
        assertIntegerSortRewrite(IndexVersion.current(), SortField.Type.INT);
    }

    /**
     * Nested sorts on integer fields in old (pre-8.19 / 9.0.x) indices must keep the nested-aware
     * {@link LongValuesComparatorSource} after the BWC int-to-long rewrite. A plain
     * {@code SortedNumericSortField(LONG)} only reads the parent doc's own values; since the integer
     * lives only in the nested children the parent appears "missing" and sorts by {@code Long.MAX_VALUE}.
     */
    public void testNestedIntegerSortOnOldIndexKeepsNestedComparator() throws IOException {
        // versions subject to the int->long BWC rewrite: pre-8.19, or the 9.0.x range
        IndexVersion oldVersion = randomBoolean()
            ? IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.INDEX_INT_SORT_INT_TYPE_8_19)
            : IndexVersionUtils.randomVersionBetween(
                IndexVersions.UPGRADE_TO_LUCENE_10_0_0,
                IndexVersionUtils.getPreviousVersion(IndexVersions.INDEX_INT_SORT_INT_TYPE)
            );
        SearchExecutionContext context = createMockSearchExecutionContext(oldVersion);
        FieldSortBuilder builder = new FieldSortBuilder("custom-integer").setNestedSort(new NestedSortBuilder("path"));
        SortField sortField = builder.build(context).field();
        // Must NOT be a SortedNumericSortField: that construction discards the nested-aware
        // comparator source and returns Long.MAX_VALUE (the LONG missing sentinel) for every parent.
        assertThat(sortField, not(instanceOf(SortedNumericSortField.class)));

        XFieldComparatorSource source = (XFieldComparatorSource) sortField.getComparatorSource();
        assertThat(source, instanceOf(LongValuesComparatorSource.class));
        assertThat(source.reducedType(), equalTo(SortField.Type.LONG));  // INT source would fail here
        assertNotNull(source.nested());
    }

    public void testIntegerSortOnOldIndexPreservesSortMode() throws IOException {
        IndexVersion oldVersion = randomBoolean()
            ? IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.INDEX_INT_SORT_INT_TYPE_8_19)
            : IndexVersionUtils.randomVersionBetween(
                IndexVersions.UPGRADE_TO_LUCENE_10_0_0,
                IndexVersionUtils.getPreviousVersion(IndexVersions.INDEX_INT_SORT_INT_TYPE)
            );
        SearchExecutionContext context = createMockSearchExecutionContext(oldVersion);

        for (SortMode sortMode : SortMode.values()) {
            SortField sortField = new FieldSortBuilder("custom-integer").sortMode(sortMode).build(context).field();
            assertThat(sortField, instanceOf(NonPruningSortField.class));
            if (sortMode == SortMode.MIN || sortMode == SortMode.MAX) {
                SortedNumericSortField numericSortField = (SortedNumericSortField) Lucene.unwrapSortField(sortField);
                assertThat(numericSortField.getNumericType(), equalTo(SortField.Type.LONG));
                assertThat(
                    numericSortField.getSelector(),
                    equalTo(sortMode == SortMode.MAX ? SortedNumericSelector.Type.MAX : SortedNumericSelector.Type.MIN)
                );
            } else {
                assertThat(sortField.getComparatorSource(), instanceOf(LongValuesComparatorSource.class));
                XFieldComparatorSource source = (XFieldComparatorSource) sortField.getComparatorSource();
                assertThat(source.reducedType(), equalTo(SortField.Type.LONG));
                assertThat(source.sortMode(), equalTo(MultiValueMode.fromString(sortMode.toString())));
            }
        }

        IndexNumericFieldData fieldData = (IndexNumericFieldData) context.getForField(
            context.getFieldType("custom-integer"),
            MappedFieldType.FielddataOperation.SEARCH
        );
        SortField indexSort = fieldData.indexSort(oldVersion, null, MultiValueMode.MAX, true);
        assertThat(indexSort, not(instanceOf(NonPruningSortField.class)));
        assertThat(indexSort, instanceOf(SortedNumericSortField.class));
        SortedNumericSortField numericIndexSort = (SortedNumericSortField) indexSort;
        assertThat(numericIndexSort.getNumericType(), equalTo(SortField.Type.LONG));
        assertThat(numericIndexSort.getSelector(), equalTo(SortedNumericSelector.Type.MAX));
    }

    private void assertIntegerSortRewrite(IndexVersion version, SortField.Type expectedType) throws IOException {
        FieldSortBuilder builder = new FieldSortBuilder("custom-integer");
        SortFieldAndFormat sff = builder.build(createMockSearchExecutionContext(version));
        if (sff.field().getType() == SortField.Type.LONG) {
            assertThat(sff.field(), instanceOf(SortedNumericSortField.class));
        }
        SortField sf = Lucene.rewriteMergeSortField(sff.field());
        assertThat(sf.getType(), equalTo(expectedType));
    }
}
