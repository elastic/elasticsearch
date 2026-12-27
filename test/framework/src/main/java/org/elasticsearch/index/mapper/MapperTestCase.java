/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.UsageTrackingQueryCachingPolicy;
import org.apache.lucene.search.similarities.BM25Similarity;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.LuceneSyntheticSourceChangesSnapshot;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.fielddata.LeafFieldData;
import org.elasticsearch.index.fieldvisitor.LeafStoredFieldLoader;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.AbstractNumericBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BlockDocValuesReader;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.termvectors.TermVectorsService;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.inference.VectorType;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptContext;
import org.elasticsearch.script.ScriptFactory;
import org.elasticsearch.script.field.DocValuesScriptFieldFactory;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.MultiValueMode;
import org.elasticsearch.search.lookup.LeafStoredFieldsLookup;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.hamcrest.Matcher;
import org.junit.Assert;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static java.util.stream.Collectors.toList;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Base class for testing {@link Mapper}s.
 */
public abstract class MapperTestCase extends MapperServiceTestCase {

    protected abstract void minimalMapping(XContentBuilder b) throws IOException;

    /**
     * Provides a way for subclasses to define minimal mappings for previous index versions
     * @param b content builder to use for building the minimal mapping
     * @param indexVersion index version the mapping should be created for
     * @throws IOException
     */
    protected void minimalMapping(XContentBuilder b, IndexVersion indexVersion) throws IOException {
        minimalMapping(b);
    }

    /**
     * When creating a mapper service on an index version in this set, no exceptions should be thrown.
     * Default: all IndexVersions
     * @return a set of supported IndexVersions
     */
    protected Set<IndexVersion> getSupportedVersions() {
        return IndexVersionUtils.allReleasedVersions();
    }

    /**
     * When creating a mapper service on an index version in this set, a
     * {@link MapperException} should be thrown. There should be no
     * deprecation warnings. Default: no IndexVersions.
     * @return a set of unsupported IndexVersions
     */
    protected Set<IndexVersion> getUnsupportedVersions() {
        return Set.of();
    }

    /**
     * Test that we get expected warnings for a specific indexVersion. Default: no-op
     * @param indexVersion to test
     */
    protected void assertWarningsForIndexVersion(IndexVersion indexVersion) {
        // no-op
    }

    /**
     * Writes the field and a sample value for it to the provided {@link XContentBuilder}.
     * To be overridden in case the field should not be written at all in documents,
     * like in the case of runtime fields.
     */
    protected void writeField(XContentBuilder builder) throws IOException {
        builder.field("field");
        builder.value(getSampleValueForDocument());
    }

    /**
     * Returns a sample value for the field, to be used in a document
     */
    protected abstract Object getSampleValueForDocument();

    /**
     * Returns a sample object for the field or exception if the field does not support parsing objects
     */
    protected Object getSampleObjectForDocument() {
        throw new UnsupportedOperationException("Field doesn't support object parsing.");
    }

    /**
     * Returns a sample value for the field, to be used when querying the field. Normally this is the same format as
     * what is indexed as part of a document, and returned by {@link #getSampleValueForDocument()}, but there
     * are cases where fields are queried differently frow how they are indexed e.g. token_count or runtime fields
     */
    protected Object getSampleValueForQuery() {
        return getSampleValueForDocument();
    }

    /**
     * This test verifies that the exists query created is the appropriate one, and aligns with the data structures
     * being created for a document with a value for the field. This can only be verified for the minimal mapping.
     * Field types that allow configurable doc_values or norms should write their own tests that creates the different
     * mappings combinations and invoke {@link #assertExistsQuery(MapperService)} to verify the behaviour.
     */
    public final void testExistsQueryMinimalMapping() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        assertExistsQuery(mapperService);
        assertParseMinimalWarnings();
    }

    /**
     * Most field types expose no embeddings, so they must throw for every requested vector type. Field types that can produce
     * embeddings override this test.
     */
    public void testEmbeddingsFieldAndFormat() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        MappedFieldType fieldType = mapperService.fieldType("field");
        assertUnsupportedEmbeddings(fieldType, null);
        for (VectorType vectorType : VectorType.values()) {
            assertUnsupportedEmbeddings(fieldType, vectorType);
        }
        assertParseMinimalWarnings();
    }

    /**
     * Asserts that the field type cannot produce embeddings of the requested type, failing with the message that
     * {@link MappedFieldType#unsupportedEmbeddings} builds.
     */
    protected static void assertUnsupportedEmbeddings(MappedFieldType fieldType, @Nullable VectorType vectorType) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> fieldType.embeddingsFieldAndFormat(vectorType));
        assertThat(
            e.getMessage(),
            equalTo(
                "Field ["
                    + fieldType.name()
                    + "] of type ["
                    + fieldType.typeName()
                    + "] does not support "
                    + (vectorType == null ? "embeddings" : "[" + vectorType + "] embeddings")
            )
        );
    }

    // TODO make this final once we've worked out what is happening with DenseVector
    public void testAggregatableConsistency() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        assertAggregatableConsistency(mapperService.fieldType("field"));
        assertParseMinimalWarnings();
    }

    protected void assertAggregatableConsistency(MappedFieldType ft) {
        if (ft.isAggregatable()) {
            try {
                ft.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "aggregation_test"));
            } catch (Exception e) {
                fail("Unexpected exception when fetching field data from aggregatable field type: " + e.getMessage());
            }
        } else {
            expectThrows(
                IllegalArgumentException.class,
                () -> ft.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "aggregation_test"))
            );
        }
    }

    /**
     * Does this field mapper support {@code ignore_malformed}?
     */
    protected abstract boolean supportsIgnoreMalformed();

    /**
     * Build an {@link ExampleMalformedValue} that parses a string.
     */
    protected final ExampleMalformedValue exampleMalformedValue(String value) {
        return exampleMalformedValue(b -> b.value(value));
    }

    /**
     * Build an {@link ExampleMalformedValue} for arbitrary xcontent.
     */
    protected final ExampleMalformedValue exampleMalformedValue(CheckedConsumer<XContentBuilder, IOException> value) {
        return new ExampleMalformedValue(this::minimalMapping, value, equalTo("unset"));
    }

    /**
     * An example of a malformed value.
     */
    public static class ExampleMalformedValue {
        private final CheckedConsumer<XContentBuilder, IOException> mapping;
        private final CheckedConsumer<XContentBuilder, IOException> value;
        private final Matcher<String> exceptionMessageMatcher;
        private final boolean skipInColumnar;

        private ExampleMalformedValue(
            CheckedConsumer<XContentBuilder, IOException> mapping,
            CheckedConsumer<XContentBuilder, IOException> value,
            Matcher<String> exceptionMessageMatcher,
            boolean skipInColumnar
        ) {
            this.mapping = mapping;
            this.value = value;
            this.exceptionMessageMatcher = exceptionMessageMatcher;
            this.skipInColumnar = skipInColumnar;
        }

        private ExampleMalformedValue(
            CheckedConsumer<XContentBuilder, IOException> mapping,
            CheckedConsumer<XContentBuilder, IOException> value,
            Matcher<String> exceptionMessageMatcher
        ) {
            this(mapping, value, exceptionMessageMatcher, false);
        }

        /**
         * Set the mapping used for this value. If not called the default is
         * {@link MapperTestCase#minimalMapping}.
         */
        public ExampleMalformedValue mapping(CheckedConsumer<XContentBuilder, IOException> newMapping) {
            return new ExampleMalformedValue(newMapping, value, exceptionMessageMatcher, skipInColumnar);
        }

        /**
         * Match error messages that contain a string.
         */
        public ExampleMalformedValue errorMatches(String contains) {
            return errorMatches(containsString(contains));
        }

        /**
         * Match the error message in an arbitrary way.
         */
        public ExampleMalformedValue errorMatches(Matcher<String> newMatcher) {
            return new ExampleMalformedValue(mapping, value, newMatcher, skipInColumnar);
        }

        /**
         * Mark this example as one that should be skipped in strict-columnar index tests.
         * Use for object-shaped values that are flattened by COLUMNAR's {@code subobjects=DISABLED}
         * rather than being detected as malformed by the field mapper.
         */
        public ExampleMalformedValue skipInColumnar() {
            return new ExampleMalformedValue(mapping, value, exceptionMessageMatcher, true);
        }
    }

    /**
     * Some example of malformed values and matches for exceptions that parsing them should create.
     */
    protected List<ExampleMalformedValue> exampleMalformedValues() {
        assertFalse("mappers that support ignore_malformed values most override exampleMalformedValues", supportsIgnoreMalformed());
        return List.of();
    }

    public final void testIgnoreMalformedFalseByDefault() throws IOException {
        for (ExampleMalformedValue example : exampleMalformedValues()) {
            assertIgnoreMalformedFalse(example.mapping, example.value, example.exceptionMessageMatcher);
        }
    }

    public final void testIgnoreMalformedExplicitlyFalse() throws IOException {
        if (false == supportsIgnoreMalformed()) {
            Exception e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
                minimalMapping(b);
                b.field("ignore_malformed", false);
            })));
            assertThat(e.getMessage(), containsString("unknown parameter [ignore_malformed] on mapper [field]"));
            return;
        }
        for (ExampleMalformedValue example : exampleMalformedValues()) {
            assertIgnoreMalformedFalse(b -> {
                example.mapping.accept(b);
                b.field("ignore_malformed", false);
            }, example.value, example.exceptionMessageMatcher);
        }
    }

    private void assertIgnoreMalformedFalse(
        CheckedConsumer<XContentBuilder, IOException> mapping,
        CheckedConsumer<XContentBuilder, IOException> value,
        Matcher<String> exceptionMessageMatcher
    ) throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(mapping));
        FieldMapper mapper = (FieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertFalse(mapper.ignoreMalformed());
        SourceToParse source = source(b -> {
            b.field("field");
            value.accept(b);
        });
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            "didn't throw while parsing " + source.source().originalBytes().utf8ToString(),
            () -> mapperService.documentMapper().parse(source)
        );
        assertThat(
            "incorrect exception while parsing " + source.source().originalBytes().utf8ToString(),
            e.getCause().getMessage(),
            exceptionMessageMatcher
        );
    }

    public final void testIgnoreMalformedTrue() throws IOException {
        if (false == supportsIgnoreMalformed()) {
            Exception e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
                minimalMapping(b);
                b.field("ignore_malformed", true);
            })));
            assertThat(e.getMessage(), containsString("unknown parameter [ignore_malformed] on mapper [field]"));
            return;
        }
        for (ExampleMalformedValue example : exampleMalformedValues()) {
            XContentBuilder mapping = fieldMapping(b -> {
                example.mapping.accept(b);
                b.field("ignore_malformed", true);
            });
            MapperService mapperService = createMapperService(mapping);
            FieldMapper mapper = (FieldMapper) mapperService.documentMapper().mappers().getMapper("field");
            assertTrue(mapper.ignoreMalformed());
            ParsedDocument doc = mapperService.documentMapper().parse(source(b -> {
                b.field("field");
                example.value.accept(b);
            }));
            List<IndexableField> fields = doc.rootDoc().getFields("field");
            assertThat(fields, empty());
            assertThat(TermVectorsService.getValues(doc.rootDoc().getFields("_ignored")), contains("field"));
        }
    }

    /**
     * In strict-columnar indices, ignore_malformed values share the per-field {@code ._on_failure} sidecar column with
     * multi-value violations instead of using the dedicated {@code ._ignore_malformed} column. Verifies the write path
     * for every malformed example the mapper declares.
     *
     * <p>Override {@link #supportsColumnarIgnoreMalformed()} and return {@code false} for field types that do not
     * support {@link org.elasticsearch.index.IndexMode#COLUMNAR} at all, or whose parsers do not preserve the raw
     * malformed input in a sidecar column (e.g. geometry types whose parsers call
     * {@link AbstractGeometryFieldMapper.MalformedValueHandler#notify(Exception)} without an {@code XContentBuilder}).
     */
    public void testIgnoreMalformedInColumnarModeUsesOnFailureColumn() throws IOException {
        assumeTrue("type doesn't support ignore_malformed", supportsIgnoreMalformed());
        assumeTrue("type not supported in columnar index mode", supportsColumnarIgnoreMalformed());
        for (ExampleMalformedValue example : exampleMalformedValues()) {
            if (example.skipInColumnar) {
                // Object-shaped values are flattened by COLUMNAR's subobjects=DISABLED rather than
                // being detected as malformed by the field mapper, so skip them here.
                continue;
            }
            CheckedConsumer<XContentBuilder, IOException> mapping = b -> {
                example.mapping.accept(b);
                b.field("ignore_malformed", true);
            };
            DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(mapping));
            ParsedDocument doc = mapper.parse(source(b -> {
                b.field("field");
                example.value.accept(b);
            }));
            FieldStorageVerifier.forField("field", doc.rootDoc()).expectOnFailure().verify();
            assertThat(TermVectorsService.getValues(doc.rootDoc().getFields("_ignored")), contains("field"));
            // Malformed values must also round-trip correctly through synthetic source.
            assertSyntheticSource(new SyntheticSourceExample(example.value, example.value, mapping), true);
        }
    }

    /**
     * Whether this field type correctly routes {@code ignore_malformed} values to the {@code ._on_failure} sidecar column
     * in a strict-columnar index. Return {@code false} when either:
     * <ul>
     *   <li>the type is rejected by {@link org.elasticsearch.index.IndexMode#COLUMNAR} altogether, or</li>
     *   <li>the type's parser does not preserve the raw malformed input (e.g. geometry types whose parsers call
     *       {@link AbstractGeometryFieldMapper.MalformedValueHandler#notify(Exception)} without an {@code XContentBuilder},
     *       so the value is silently dropped and nothing reaches the sidecar column).</li>
     * </ul>
     */
    protected boolean supportsColumnarIgnoreMalformed() {
        return true;
    }

    protected void assertIgnoredSourceIsEmpty(ParsedDocument doc) {
        Set<String> ignoredFields = doc.rootDoc()
            .getFields(IgnoredSourceFieldMapper.NAME)
            .stream()
            .flatMap(field -> IgnoredSourceFieldMapper.CoalescedIgnoredSourceEncoding.decode(field.binaryValue()).stream())
            .map(IgnoredSourceFieldMapper.NameValue::name)
            .collect(Collectors.toSet());

        assertThat(ignoredFields, empty());
    }

    protected void assertExistsQuery(MapperService mapperService) throws IOException {
        LuceneDocument fields = mapperService.documentMapper().parse(source(this::writeField)).rootDoc();
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(mapperService);
        MappedFieldType fieldType = mapperService.fieldType("field");
        Query query = fieldType.existsQuery(searchExecutionContext);
        assertExistsQuery(fieldType, query, fields);
    }

    protected void assertExistsQuery(MappedFieldType fieldType, Query query, LuceneDocument fields) {
        if (fieldType.hasDocValues() || fieldType.getTextSearchInfo().hasNorms()) {
            assertThat(query, instanceOf(FieldExistsQuery.class));
            FieldExistsQuery fieldExistsQuery = (FieldExistsQuery) query;
            assertEquals("field", fieldExistsQuery.getField());
            assertNoFieldNamesField(fields);
        } else {
            assertThat(query, instanceOf(TermQuery.class));
            TermQuery termQuery = (TermQuery) query;
            assertEquals(FieldNamesFieldMapper.NAME, termQuery.getTerm().field());
            // we always perform a term query against _field_names, even when the field
            // is not added to _field_names because it is not indexed nor stored
            assertEquals("field", termQuery.getTerm().text());
            assertNoDocValuesField(fields, "field");
            IndexType indexType = fieldType.indexType();
            if (indexType.hasPoints() || indexType.hasTerms() || fieldType.isStored()) {
                assertNotNull(fields.getField(FieldNamesFieldMapper.NAME));
            } else {
                assertNoFieldNamesField(fields);
            }
        }
    }

    protected static void assertNoFieldNamesField(LuceneDocument fields) {
        assertNull(fields.getField(FieldNamesFieldMapper.NAME));
    }

    protected static void assertHasNorms(LuceneDocument doc, String field) {
        List<IndexableField> fields = doc.getFields(field);
        for (IndexableField indexableField : fields) {
            IndexableFieldType indexableFieldType = indexableField.fieldType();
            if (indexableFieldType.indexOptions() != IndexOptions.NONE) {
                assertFalse(indexableFieldType.omitNorms());
                return;
            }
        }
        fail("field [" + field + "] should be indexed but it isn't");
    }

    protected static void assertNoDocValuesField(LuceneDocument doc, String field) {
        List<IndexableField> fields = doc.getFields(field);
        for (IndexableField indexableField : fields) {
            assertEquals(DocValuesType.NONE, indexableField.fieldType().docValuesType());
        }
    }

    protected <T> void assertDimension(boolean isDimension, Function<T, Boolean> checker) throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", isDimension);
        }));

        @SuppressWarnings("unchecked") // Syntactic sugar in tests
        T fieldType = (T) mapperService.fieldType("field");
        assertThat(checker.apply(fieldType), equalTo(isDimension));
    }

    public void assertTimeSeriesIndexing() throws IOException {
        assertTimeSeriesIndexing(IndexVersions.TIME_SERIES_DIMENSIONS_USE_SKIPPERS, true, true);
        assertTimeSeriesIndexing(IndexVersions.TIME_SERIES_DIMENSIONS_USE_SKIPPERS, false, false);
        assertTimeSeriesIndexing(IndexVersions.TIME_SERIES_ALL_FIELDS_USE_SKIPPERS, true, true);
        assertTimeSeriesIndexing(IndexVersions.TIME_SERIES_ALL_FIELDS_USE_SKIPPERS, false, true);
        assertTimeSeriesIndexing(IndexVersions.TIME_SERIES_USE_SYNTHETIC_ID, true, false);
        assertTimeSeriesIndexing(IndexVersions.TIME_SERIES_USE_SYNTHETIC_ID, false, false);
    }

    public void assertTimeSeriesIndexing(IndexVersion indexVersion, boolean isDimension, boolean hasSkippers) throws IOException {

        // In time series mode, index=false and skippers=true for all fields,
        // regardless of their dimension status

        Settings settings = Settings.builder()
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put("index.routing_path", "dim")
            .build();
        MapperService mapperService = createMapperService(indexVersion, settings, fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", isDimension);
        }));
        assumeTrue("Skippers disabled by feature flag", mapperService.getIndexSettings().useDocValuesSkipper());

        ParsedDocument doc = mapperService.documentMapper().parse(source(TimeSeriesRoutingHashFieldMapper.DUMMY_ENCODED_VALUE, b -> {
            writeField(b);
            b.field("@timestamp", "2025-11-14T12:00:00.000Z");
            b.field("dim", "foo");
        }, null));
        IndexableField field = doc.rootDoc().getField("field");

        if (hasSkippers) {
            assertSame(DocValuesSkipIndexType.RANGE, field.fieldType().docValuesSkipIndexType());
            assertSame(IndexOptions.NONE, field.fieldType().indexOptions());
            assertEquals(0, field.fieldType().pointDimensionCount());
            assertEquals(IndexType.skippers(), mapperService.fieldType("field").indexType());
        } else {
            assertSame(DocValuesSkipIndexType.NONE, field.fieldType().docValuesSkipIndexType());
            assertTrue(mapperService.fieldType("field").indexType().hasDenseIndex());
        }

    }

    protected <T> void assertMetricType(String metricType, Function<T, Enum<TimeSeriesParams.MetricType>> checker) throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_metric", metricType);
        }));

        @SuppressWarnings("unchecked") // Syntactic sugar in tests
        T fieldType = (T) mapperService.fieldType("field");
        assertThat(checker.apply(fieldType).toString(), equalTo(metricType));
    }

    public final void testEmptyName() {
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(mapping(b -> {
            b.startObject("");
            minimalMapping(b);
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("field name cannot be an empty string"));
    }

    public final void testBlankName() {
        IndexVersion version = getVersion();
        assumeTrue("blank field names are rejected from 8.6.0 onwards", version.onOrAfter(IndexVersions.V_8_6_0));
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(version, mapping(b -> {
            b.startObject("  ");
            minimalMapping(b);
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("field name cannot contain only whitespaces"));
    }

    public final void testMinimalSerializesToItself() throws IOException {
        XContentBuilder orig = JsonXContent.contentBuilder().startObject();
        mappingToXContent(createMapperService(fieldMapping(this::minimalMapping)), orig, ToXContent.EMPTY_PARAMS);
        orig.endObject();
        XContentBuilder parsedFromOrig = JsonXContent.contentBuilder().startObject();
        mappingToXContent(createMapperService(orig), parsedFromOrig, ToXContent.EMPTY_PARAMS);
        parsedFromOrig.endObject();
        assertEquals(Strings.toString(orig), Strings.toString(parsedFromOrig));
        assertParseMinimalWarnings();
    }

    public final void testMinimalToMaximal() throws IOException {
        XContentBuilder orig = JsonXContent.contentBuilder().startObject();
        mappingToXContent(createMapperService(fieldMapping(this::minimalMapping)), orig, INCLUDE_DEFAULTS);
        orig.endObject();
        XContentBuilder parsedFromOrig = JsonXContent.contentBuilder().startObject();
        mappingToXContent(createMapperService(orig), parsedFromOrig, INCLUDE_DEFAULTS);
        parsedFromOrig.endObject();
        assertEquals(Strings.toString(orig), Strings.toString(parsedFromOrig));
        assertParseMaximalWarnings();
    }

    public final void testTotalFieldsCount() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        assertEquals(1, mapperService.documentMapper().mapping().getRoot().getTotalFieldsCount());
        assertParseMinimalWarnings();
    }

    public void testNotIndexed() throws IOException {
        ParameterChecker checker = new ParameterChecker();
        registerParameters(checker);
        assumeTrue("mapper must support the 'index' parameter", checker.checkedParameters.contains("index"));

        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("index", false);
        }));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", getSampleValueForDocument())));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        for (var field : fields) {
            assertThat(field.fieldType().indexOptions(), equalTo(IndexOptions.NONE));
        }
    }

    public void testDisableDefaultIndex() throws IOException {
        ParameterChecker checker = new ParameterChecker();
        registerParameters(checker);
        assumeTrue("mapper must support the 'index' parameter", checker.checkedParameters.contains("index"));

        var settings = Settings.builder().put(IndexSettings.INDEX_DISABLED_BY_DEFAULT.getKey(), true).build();
        var mapperService = createMapperService(settings, fieldMapping(this::minimalMapping));
        var documentMapper = mapperService.documentMapper();

        ParsedDocument doc = documentMapper.parse(source(b -> b.field("field", this.getSampleValueForDocument())));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        for (var field : fields) {
            assertThat(field.fieldType().indexOptions(), equalTo(defaultDisabledIndexOption()));
        }
    }

    /**
     * Most field types default to disabled indexing when IndexSettings.INDEX_DISABLED_BY_DEFAULT is set.
     * Text-like fields are the notable exception.
     */
    protected IndexOptions defaultDisabledIndexOption() {
        return IndexOptions.NONE;
    }

    /**
     * For field types whose doc values are disabled by default, an explicit {@code "doc_values": false} must be equivalent to omitting
     * it: the mapping serializes without {@code doc_values} (as older versions do) and the two forms can be merged in either direction.
     */
    protected final void assertExplicitDocValuesFalseMatchesDisabledDefault() throws IOException {
        XContentBuilder omitted = fieldMapping(this::minimalMapping);
        XContentBuilder explicit = fieldMapping(b -> {
            minimalMapping(b);
            b.field("doc_values", false);
        });

        MapperService mapperService = createMapperService(omitted);
        merge(mapperService, explicit);
        assertEquals(Strings.toString(omitted), mapperService.documentMapper().mappingSource().toString());

        mapperService = createMapperService(explicit);
        merge(mapperService, explicit);
        merge(mapperService, omitted);
        assertEquals(Strings.toString(omitted), mapperService.documentMapper().mappingSource().toString());
    }

    protected final void assertParseMinimalWarnings() {
        String[] warnings = getParseMinimalWarnings();
        if (warnings.length > 0) {
            assertWarnings(warnings);
        }
    }

    protected final void assertParseMaximalWarnings() {
        String[] warnings = getParseMaximalWarnings();
        if (warnings.length > 0) {
            assertWarnings(warnings);
        }
    }

    protected String[] getParseMinimalWarnings() {
        // Most mappers don't emit any warnings
        return Strings.EMPTY_ARRAY;
    }

    protected String[] getParseMinimalWarnings(IndexVersion indexVersion) {
        return getParseMinimalWarnings();
    }

    protected String[] getParseMaximalWarnings() {
        // Most mappers don't emit any warnings
        return Strings.EMPTY_ARRAY;
    }

    /**
     * Override to disable testing {@code meta} in fields that don't support it.
     */
    protected boolean supportsMeta() {
        return true;
    }

    /**
     * Override to disable testing {@code copy_to} in fields that don't support it.
     */
    protected boolean supportsCopyTo() {
        return true;
    }

    /**
     * Override to disable testing that a multi-field can be added to the mapped field by a dynamic update, in fields that
     * don't support multi-fields.
     */
    protected boolean supportsDynamicallyAddedMultiFields() {
        return true;
    }

    /**
     * A multi-field discovered while parsing a document is added to a field that is already mapped. The update that results has to
     * restate the field as it is mapped, so that merging it adds the sub-field and leaves everything else about the field as it was.
     */
    public final void testDynamicMultiField() throws IOException {
        assumeTrue("Field doesn't support dynamically added multi-fields", supportsDynamicallyAddedMultiFields());
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        assertParseMinimalWarnings();
        Map<String, Object> expected = XContentHelper.convertToMap(
            mapperService.documentMapper().mappingSource().uncompressed(),
            true,
            XContentType.JSON
        ).v2();

        MappingParserContext parserContext = mapperService.parserContext();
        FieldMapper.Builder multiField = (FieldMapper.Builder) parserContext.typeParser("keyword")
            .parse("dynamic_sub", new HashMap<>(), parserContext);
        DocumentParserContext context = new TestDocumentParserContext(mapperService);
        context.updateMapping("field", builder -> ((FieldMapper.Builder) builder).addMultiField(multiField));
        List<Mapper.Builder> added = context.getDynamicMappers("field");
        assertThat(added, hasSize(1));

        merge(
            mapperService,
            MapperService.MergeReason.MAPPING_AUTO_UPDATE,
            "{\"_doc\":{\"properties\":" + Strings.toString(added.get(0)) + "}}"
        );

        @SuppressWarnings("unchecked")
        Map<String, Object> properties = (Map<String, Object>) ((Map<String, Object>) expected.get("_doc")).get("properties");
        @SuppressWarnings("unchecked")
        Map<String, Object> field = (Map<String, Object>) properties.get("field");
        @SuppressWarnings("unchecked")
        Map<String, Object> fields = (Map<String, Object>) field.computeIfAbsent("fields", k -> new LinkedHashMap<String, Object>());
        fields.put("dynamic_sub", Map.of("type", "keyword"));
        assertEquals(
            expected,
            XContentHelper.convertToMap(mapperService.documentMapper().mappingSource().uncompressed(), true, XContentType.JSON).v2()
        );
        // parsing the stored mapping again to merge into it warns as creating it did
        assertParseMinimalWarnings();
    }

    protected void metaMapping(XContentBuilder b) throws IOException {
        minimalMapping(b);
    }

    public final void testMeta() throws IOException {
        assumeTrue("Field doesn't support meta", supportsMeta());
        XContentBuilder mapping = fieldMapping(b -> {
            metaMapping(b);
            b.field("meta", Collections.singletonMap("foo", "bar"));
        });
        MapperService mapperService = createMapperService(mapping);
        assertEquals(
            XContentHelper.convertToMap(BytesReference.bytes(mapping), false, mapping.contentType()).v2(),
            XContentHelper.convertToMap(mapperService.documentMapper().mappingSource().uncompressed(), false, mapping.contentType()).v2()
        );

        mapping = fieldMapping(this::metaMapping);
        merge(mapperService, mapping);
        assertEquals(
            XContentHelper.convertToMap(BytesReference.bytes(mapping), false, mapping.contentType()).v2(),
            XContentHelper.convertToMap(mapperService.documentMapper().mappingSource().uncompressed(), false, mapping.contentType()).v2()
        );

        mapping = fieldMapping(b -> {
            metaMapping(b);
            b.field("meta", Collections.singletonMap("baz", "quux"));
        });
        merge(mapperService, mapping);
        assertEquals(
            XContentHelper.convertToMap(BytesReference.bytes(mapping), false, mapping.contentType()).v2(),
            XContentHelper.convertToMap(mapperService.documentMapper().mappingSource().uncompressed(), false, mapping.contentType()).v2()
        );
    }

    public void testBoostNotAllowed() throws IOException {
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(boostNotAllowedIndexVersion(), fieldMapping(b -> {
                minimalMapping(b);
                b.field("boost", 2.0);
            }))
        );
        assertThat(e.getMessage(), anyOf(containsString("Unknown parameter [boost]"), containsString("[boost : 2.0]")));

        assertParseMinimalWarnings();
    }

    protected IndexVersion boostNotAllowedIndexVersion() {
        return IndexVersions.V_8_0_0;
    }

    /**
     * Use a {@linkplain ValueFetcher} to extract values from doc values.
     */
    protected final List<?> fetchFromDocValues(MapperService mapperService, MappedFieldType ft, DocValueFormat format, Object sourceValue)
        throws IOException {

        SetOnce<List<?>> result = new SetOnce<>();
        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(mapperService.documentMapper().parse(source(b -> b.field(ft.name(), sourceValue))).rootDoc());
        }, iw -> {
            SearchLookup lookup = new SearchLookup(
                mapperService::fieldType,
                fieldDataLookup(mapperService),
                SourceProvider.fromLookup(mapperService.mappingLookup(), null, mapperService.getMapperMetrics().sourceFieldMetrics(), null)
            );
            ValueFetcher valueFetcher = new DocValueFetcher(format, lookup.getForField(ft, MappedFieldType.FielddataOperation.SEARCH));
            IndexSearcher searcher = newSearcher(iw);
            LeafReaderContext context = searcher.getIndexReader().leaves().get(0);
            Source source = lookup.getSource(context, 0);
            valueFetcher.setNextReader(context);
            result.set(valueFetcher.fetchValues(source, 0, new ArrayList<>()));
        });
        return result.get();
    }

    protected void assertScriptDocValues(MapperService mapperService, Object sourceValue, Matcher<List<?>> dvMatcher) throws IOException {
        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(mapperService.documentMapper().parse(source(b -> b.field("field", sourceValue))).rootDoc());
        }, iw -> {
            IndexSearcher searcher = newSearcher(iw);
            MappedFieldType ft = mapperService.fieldType("field");
            SourceProvider sourceProvider = mapperService.mappingLookup().isSourceSynthetic() ? (ctx, doc) -> {
                throw new IllegalArgumentException("Can't load source in scripts in synthetic mode");
            } : SourceProvider.fromLookup(mapperService.mappingLookup(), null, mapperService.getMapperMetrics().sourceFieldMetrics(), null);
            SearchLookup searchLookup = new SearchLookup(null, null, sourceProvider);
            IndexFieldData<?> sfd = ft.fielddataBuilder(
                new FieldDataContext(
                    "",
                    mapperService.getIndexSettings(),
                    () -> searchLookup,
                    Set::of,
                    () -> false,
                    MappedFieldType.FielddataOperation.SCRIPT
                )
            ).build(null, null);
            LeafFieldData lfd = sfd.load(getOnlyLeafReader(searcher.getIndexReader()).getContext());
            DocValuesScriptFieldFactory sff = lfd.getScriptFieldFactory("field");
            sff.setNextDocId(0);
            assertThat(sff.toScriptDocValues(), dvMatcher);
        });
    }

    private class UpdateCheck {
        final String paramName;
        final XContentBuilder init;
        final XContentBuilder update;
        final BiConsumer<MapperService, FieldMapper> check;

        private UpdateCheck(String paramName, CheckedConsumer<XContentBuilder, IOException> update, Consumer<FieldMapper> check)
            throws IOException {
            this.paramName = paramName;
            this.init = fieldMapping(MapperTestCase.this::minimalMapping);
            this.update = fieldMapping(b -> {
                minimalMapping(b);
                update.accept(b);
            });
            this.check = (mapperService, mapper) -> check.accept(mapper);
        }

        private UpdateCheck(
            String paramName,
            CheckedConsumer<XContentBuilder, IOException> init,
            CheckedConsumer<XContentBuilder, IOException> update,
            BiConsumer<MapperService, FieldMapper> check
        ) throws IOException {
            this.paramName = paramName;
            this.init = fieldMapping(init);
            this.update = fieldMapping(update);
            this.check = check;
        }
    }

    private record ConflictCheck(String param, XContentBuilder init, XContentBuilder update) {}

    public class ParameterChecker {

        List<UpdateCheck> updateChecks = new ArrayList<>();
        List<ConflictCheck> conflictChecks = new ArrayList<>();
        Set<String> checkedParameters = new HashSet<>();

        /**
         * Register a check that a parameter can be updated, using the minimal mapping as a base
         *
         * @param param  the parameter name
         * @param update a field builder applied on top of the minimal mapping
         * @param check  a check that the updated parameter has been applied to the FieldMapper
         */
        public void registerUpdateCheck(String param, CheckedConsumer<XContentBuilder, IOException> update, Consumer<FieldMapper> check)
            throws IOException {
            checkedParameters.add(param);
            updateChecks.add(new UpdateCheck(param, update, check));
        }

        /**
         * Register a check that a parameter can be updated
         *
         * @param param  the parameter name
         * @param init   the initial mapping
         * @param update the updated mapping
         * @param check  a check that the updated parameter has been applied to the FieldMapper
         */
        public void registerUpdateCheck(
            String param,
            CheckedConsumer<XContentBuilder, IOException> init,
            CheckedConsumer<XContentBuilder, IOException> update,
            Consumer<FieldMapper> check
        ) throws IOException {
            registerUpdateCheck(param, init, update, (mapperService, mapper) -> check.accept(mapper));
        }

        /**
         * Register a check that a parameter can be updated, for a check that needs the {@link MapperService}, such as one on the
         * mapping the updated field serializes to
         *
         * @param param  the parameter name
         * @param init   the initial mapping
         * @param update the updated mapping
         * @param check  a check that the updated parameter has been applied, given the mapper service and the updated FieldMapper
         */
        public void registerUpdateCheck(
            String param,
            CheckedConsumer<XContentBuilder, IOException> init,
            CheckedConsumer<XContentBuilder, IOException> update,
            BiConsumer<MapperService, FieldMapper> check
        ) throws IOException {
            checkedParameters.add(param);
            updateChecks.add(new UpdateCheck(param, init, update, check));
        }

        /**
         * Register a check that a parameter update will cause a conflict, using the minimal mapping as a base
         *
         * @param param  the parameter name, expected to appear in the error message
         * @param update a field builder applied on top of the minimal mapping
         */
        public void registerConflictCheck(String param, CheckedConsumer<XContentBuilder, IOException> update) throws IOException {
            checkedParameters.add(param);
            conflictChecks.add(new ConflictCheck(param, fieldMapping(MapperTestCase.this::minimalMapping), fieldMapping(b -> {
                minimalMapping(b);
                update.accept(b);
            })));
        }

        /**
         * Register a check that a parameter update will cause a conflict
         *
         * @param param  the parameter name, expected to appear in the error message
         * @param init   the initial mapping
         * @param update the updated mapping
         */
        public void registerConflictCheck(String param, XContentBuilder init, XContentBuilder update) {
            checkedParameters.add(param);
            conflictChecks.add(new ConflictCheck(param, init, update));
        }

        /**
         * Register a parameter returned from getParameters() that cannot actually be configured,
         * for example script parameters on NumberFieldMapper for numeric types that don't implement
         * scripting.
         * @param param the parameter name
         */
        public void registerIgnoredParameter(String param) {
            checkedParameters.add(param);
        }

        /**
         * Asserts that every parameter returned by the given builder's {@link FieldMapper.Builder#getParameters()}
         * has been registered with either an update check or a conflict check.
         */
        public void ensureAllParametersAreCovered(FieldMapper.Builder builder) {
            Set<String> uncovered = Arrays.stream(builder.getParameters()).map(p -> p.name).collect(Collectors.toSet());
            uncovered.removeAll(checkedParameters);
            uncovered.remove("meta");   // meta checked by testMeta()
            uncovered.remove("ignore_malformed");   // ignore_malformed checked by testIgnoreMalformedXXX
            assertTrue("Some parameters are not covered by either an update check or a conflict check: " + uncovered, uncovered.isEmpty());
        }
    }

    protected abstract void registerParameters(ParameterChecker checker) throws IOException;

    private static FieldMapper.Builder findChildBuilder(String name, MappingBuilder mappings) {
        for (Mapper.Builder child : mappings.rootBuilder().getChildBuilders()) {
            if (name.equals(child.leafName()) && child instanceof FieldMapper.Builder mb) {
                return mb;
            }
        }
        return null;
    }

    public void testAllParametersAreChecked() throws IOException {
        ParameterChecker checker = new ParameterChecker();
        registerParameters(checker);

        MappingBuilder rootBuilder = parseMappings(fieldMapping(this::minimalMapping));
        FieldMapper.Builder builder = findChildBuilder("field", rootBuilder);
        assumeTrue("mapper does not provide a merge builder", builder != null);
        checker.ensureAllParametersAreCovered(builder);
        assertParseMinimalWarnings();
    }

    public void testUpdates() throws IOException {
        ParameterChecker checker = new ParameterChecker();
        registerParameters(checker);
        if (supportsIgnoreMalformed()) {
            checker.registerUpdateCheck("ignore_malformed", b -> b.field("ignore_malformed", true), m -> assertTrue(m.ignoreMalformed()));
        } else {
            MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
            Exception e = expectThrows(
                MapperParsingException.class,
                "No conflict when setting parameter [ignore_malformed]",
                () -> merge(mapperService, fieldMapping(b -> {
                    minimalMapping(b);
                    b.field("ignore_malformed", true);
                }))
            );
            assertThat(e.getMessage(), containsString("unknown parameter [ignore_malformed] on mapper [field]"));
        }

        for (UpdateCheck updateCheck : checker.updateChecks) {
            MapperService mapperService = createMapperService(updateCheck.init);
            merge(mapperService, updateCheck.update);
            FieldMapper mapper = (FieldMapper) mapperService.documentMapper().mappers().getMapper("field");
            updateCheck.check.accept(mapperService, mapper);
            // do it again to ensure that we don't get conflicts the second time
            merge(mapperService, updateCheck.update);
            mapper = (FieldMapper) mapperService.documentMapper().mappers().getMapper("field");
            updateCheck.check.accept(mapperService, mapper);
        }
        for (ConflictCheck conflictCheck : checker.conflictChecks) {
            String param = conflictCheck.param();
            MapperService mapperService = createMapperService(conflictCheck.init());
            // merging the same change is fine
            merge(mapperService, conflictCheck.init());
            // merging the conflicting update should throw an exception
            Exception e = expectThrows(
                IllegalArgumentException.class,
                "No conflict when updating parameter [" + param + "]",
                () -> merge(mapperService, conflictCheck.update())
            );
            assertThat(
                e.getMessage(),
                anyOf(
                    containsString("Cannot update parameter [" + param + "]"),
                    containsString("different [" + param + "]"),
                    containsString("[" + param + "] cannot be ")
                )
            );
        }
        assertParseMaximalWarnings();
    }

    public void testParameterSerialization() throws IOException {
        ParameterChecker checker = new ParameterChecker();
        registerParameters(checker);

        for (UpdateCheck updateCheck : checker.updateChecks) {
            String initSerialized = serializeMapping(createMapperService(updateCheck.init));
            String updateSerialized = serializeMapping(createMapperService(updateCheck.update));
            assertTrue(
                "serialized mapping for update check on ["
                    + updateCheck.paramName
                    + "] should contain the parameter name"
                    + " in either init or update mapping. Init: "
                    + initSerialized
                    + "; Update: "
                    + updateSerialized,
                initSerialized.contains(updateCheck.paramName) || updateSerialized.contains(updateCheck.paramName)
            );
        }

        for (ConflictCheck conflictCheck : checker.conflictChecks) {
            String param = conflictCheck.param();
            String initSerialized = serializeMapping(createMapperService(conflictCheck.init));
            String updateSerialized = serializeMapping(createMapperService(conflictCheck.update));
            assertTrue(
                "serialized mapping for conflict check on ["
                    + param
                    + "] should contain the parameter name"
                    + " in either init or update mapping. Init: "
                    + initSerialized
                    + "; Update: "
                    + updateSerialized,
                initSerialized.contains(param) || updateSerialized.contains(param)
            );
        }

        assertParseMaximalWarnings();
    }

    private static String serializeMapping(MapperService mapperService) throws IOException {
        XContentBuilder builder = JsonXContent.contentBuilder().startObject();
        mappingToXContent(mapperService, builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        return Strings.toString(builder);
    }

    public final void testTextSearchInfoConsistency() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        MappedFieldType fieldType = mapperService.fieldType("field");
        if (fieldType.getTextSearchInfo() == TextSearchInfo.NONE) {
            expectThrows(IllegalArgumentException.class, () -> fieldType.termQuery(null, null));
        } else {
            SearchExecutionContext searchExecutionContext = createSearchExecutionContext(mapperService);
            assertNotNull(fieldType.termQuery(getSampleValueForQuery(), searchExecutionContext));
        }
        assertSearchable(fieldType);
        assertParseMinimalWarnings();
    }

    protected void assertSearchable(MappedFieldType fieldType) {
        assertEquals(fieldType.isSearchable(), fieldType.getTextSearchInfo() != TextSearchInfo.NONE);
    }

    /**
     * Asserts that fetching a single value from doc values and from the native
     * {@link MappedFieldType#valueFetcher} produce the same results.
     * <p>
     * Generally this method covers many many random cases but rarely. So if
     * it fails its generally a good idea to capture its randomized
     * parameters into a new method so we can be sure we consistently test
     * any unique and interesting failure case. See the tests for
     * {@link DateFieldMapper} for some examples.
     */
    public final void testFetch() throws IOException {
        MapperService mapperService = randomFetchTestMapper();
        try {
            MappedFieldType ft = mapperService.fieldType("field");
            assertFetch(mapperService, "field", generateRandomInputValue(ft), randomFetchTestFormat());
        } finally {
            assertParseMinimalWarnings();
        }
    }

    /**
     * Asserts that fetching many values from doc values and from the native
     * {@link MappedFieldType#valueFetcher} produce the same results.
     * <p>
     * Generally this method covers many many random cases but rarely. So if
     * it fails its generally a good idea to capture its randomized
     * parameters into a new method so we can be sure we consistently test
     * any unique and interesting failure case. See the tests for
     * {@link DateFieldMapper} for some examples.
     */
    public final void testFetchMany() throws IOException {
        MapperService mapperService = randomFetchTestMapper();
        try {
            MappedFieldType ft = mapperService.fieldType("field");
            int count = between(2, 10);
            List<Object> values = new ArrayList<>(count);
            while (values.size() < count) {
                values.add(generateRandomInputValue(ft));
            }
            assertFetchMany(mapperService, "field", values, randomFetchTestFormat(), count);
        } finally {
            assertParseMinimalWarnings();
        }
    }

    protected final MapperService randomFetchTestMapper() throws IOException {
        return createMapperService(mapping(b -> {
            b.startObject("field");
            randomFetchTestFieldConfig(b);
            b.endObject();
        }));
    }

    /**
     * Field configuration for {@link #testFetch} and {@link #testFetchMany}.
     * Default implementation delegates to {@link #minimalMapping} but can
     * be overridden to randomize the field type and options.
     */
    protected void randomFetchTestFieldConfig(XContentBuilder b) throws IOException {
        minimalMapping(b);
    }

    /**
     * A random format to use when tripping in {@link #testFetch} and
     * {@link #testFetchMany}.
     */
    protected String randomFetchTestFormat() {
        return null;
    }

    /**
     * Test that dimension parameter is not updateable
     */
    protected void registerDimensionChecks(ParameterChecker checker) throws IOException {
        // dimension cannot be updated
        checker.registerConflictCheck("time_series_dimension", b -> b.field("time_series_dimension", true));
        checker.registerConflictCheck("time_series_dimension", fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", false);
        }), fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", true);
        }));
        checker.registerConflictCheck("time_series_dimension", fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", true);
        }), fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", false);
        }));
    }

    protected void registerScriptChecks(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck("script", fieldMapping(b -> {
            minimalMapping(b);
            b.field("script", "empty");
        }), fieldMapping(b -> {
            minimalMapping(b);
            b.field("script", "non-empty");
        }));
        checker.registerUpdateCheck("on_script_error", b -> {
            minimalMapping(b);
            b.field("script", "empty");
            b.field("on_script_error", "continue");
        }, b -> {
            minimalMapping(b);
            b.field("script", "empty");
            b.field("on_script_error", "fail");
        }, m -> assertThat(m.builderParams.onScriptError(), equalTo(OnScriptError.FAIL)));
    }

    /**
     * Create a random {@code _source} value for this field. Must be compatible
     * with {@link XContentBuilder#value(Object)} and the field's parser.
     */
    protected abstract Object generateRandomInputValue(MappedFieldType ft);

    /**
     * Assert that fetching many values using {@link MappedFieldType#valueFetcher}
     * produces the same values as fetching using doc values.
     */
    protected void assertFetchMany(MapperService mapperService, String field, Object value, String format, int count) throws IOException {
        assertFetch(mapperService, field, value, format);
    }

    /**
     * Assert that fetching a value using {@link MappedFieldType#valueFetcher}
     * produces the same value as fetching using doc values.
     */
    protected void assertFetch(MapperService mapperService, String field, Object value, String format) throws IOException {
        MappedFieldType ft = mapperService.fieldType(field);
        MappedFieldType.FielddataOperation fdt = MappedFieldType.FielddataOperation.SEARCH;
        SourceToParse source = source(b -> b.field(ft.name(), value));
        ValueFetcher docValueFetcher = new DocValueFetcher(
            ft.docValueFormat(format, null),
            ft.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "test"))
                .build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService())
        );
        SearchExecutionContext searchExecutionContext = mock(SearchExecutionContext.class);
        when(searchExecutionContext.getIndexSettings()).thenReturn(mapperService.getIndexSettings());
        when(searchExecutionContext.isSourceEnabled()).thenReturn(true);
        when(searchExecutionContext.sourcePath(field)).thenReturn(Set.of(field));
        when(searchExecutionContext.getForField(ft, fdt)).thenAnswer(inv -> fieldDataLookup(mapperService).apply(ft, () -> {
            throw new UnsupportedOperationException();
        }, fdt));
        ValueFetcher nativeFetcher = ft.valueFetcher(searchExecutionContext, format);
        ParsedDocument doc = mapperService.documentMapper().parse(source);
        withLuceneIndex(mapperService, iw -> iw.addDocuments(doc.docs()), ir -> {
            Source s = SourceProvider.fromLookup(
                mapperService.mappingLookup(),
                null,
                mapperService.getMapperMetrics().sourceFieldMetrics(),
                null
            ).getSource(ir.leaves().get(0), 0);
            docValueFetcher.setNextReader(ir.leaves().get(0));
            nativeFetcher.setNextReader(ir.leaves().get(0));
            List<Object> fromDocValues = docValueFetcher.fetchValues(s, 0, new ArrayList<>());
            List<Object> fromNative = nativeFetcher.fetchValues(s, 0, new ArrayList<>());
            /*
             * The native fetcher uses byte, short, etc but doc values always
             * uses long or double. This difference is fine because on the outside
             * users can't see it.
             */
            fromNative = fromNative.stream().map(o -> {
                if (o instanceof Integer || o instanceof Short || o instanceof Byte) {
                    return ((Number) o).longValue();
                }
                if (o instanceof Float) {
                    return ((Float) o).doubleValue();
                }
                return o;
            }).collect(toList());

            if (dedupAfterFetch()) {
                fromNative = fromNative.stream().distinct().collect(Collectors.toList());
            }
            /*
             * Doc values sort according to something appropriate to the field
             * and the native fetchers usually don't sort. We're ok with this
             * difference. But we have to convince the test we're ok with it.
             */
            assertThat("fetching " + value, fromNative, containsInAnyOrder(fromDocValues.toArray()));
        });
    }

    /**
     * A few field types (e.g. keyword fields) don't allow duplicate values, so in those cases we need to de-dup our expected values.
     * Field types where this is the case should overwrite this. The default is to not de-duplicate though.
     */
    protected boolean dedupAfterFetch() {
        return false;
    }

    /**
     * @return whether or not this field type supports access to its values from a SearchLookup
     */
    protected boolean supportsSearchLookup() {
        return true;
    }

    /**
     * Checks that field data from this field produces the same values for query-time
     * scripts and for index-time scripts
     */
    public final void testIndexTimeFieldData() throws IOException {
        assumeTrue("Field type does not support access via search lookup", supportsSearchLookup());
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        assertParseMinimalWarnings();
        MappedFieldType fieldType = mapperService.fieldType("field");
        if (fieldType.isAggregatable() == false) {
            return; // No field data available, so we ignore
        }
        SourceToParse source = source(this::writeField);
        ParsedDocument doc = mapperService.documentMapper().parse(source);

        withLuceneIndex(mapperService, iw -> iw.addDocument(doc.rootDoc()), ir -> {

            LeafReaderContext ctx = ir.leaves().get(0);

            DocValuesScriptFieldFactory docValuesFieldSource = fieldType.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "test"))
                .build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService())
                .load(ctx)
                .getScriptFieldFactory("test");
            docValuesFieldSource.setNextDocId(0);

            DocumentLeafReader reader = new DocumentLeafReader(doc.rootDoc(), Collections.emptyMap());
            DocValuesScriptFieldFactory indexData = fieldType.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "test"))
                .build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService())
                .load(reader.getContext())
                .getScriptFieldFactory("test");

            indexData.setNextDocId(0);

            // compare index and search time fielddata
            assertThat(docValuesFieldSource.toScriptDocValues(), equalTo(indexData.toScriptDocValues()));
        });
    }

    protected boolean supportsStoredFields() {
        return true;
    }

    protected void minimalStoreMapping(XContentBuilder b) throws IOException {
        minimalMapping(b);
        b.field("store", true);
    }

    /**
     * Checks that loading stored fields for this field produces the same set of values
     * for query time scripts and index time scripts
     */
    public final void testIndexTimeStoredFieldsAccess() throws IOException {

        assumeTrue("Field type does not support stored fields", supportsStoredFields());
        MapperService mapperService = createMapperService(fieldMapping(this::minimalStoreMapping));
        assertParseMinimalWarnings();

        MappedFieldType fieldType = mapperService.fieldType("field");
        SourceToParse source = source(this::writeField);
        ParsedDocument doc = mapperService.documentMapper().parse(source);

        SearchLookup lookup = new SearchLookup(
            f -> fieldType,
            (f, s, t) -> { throw new UnsupportedOperationException(); },
            (ctx, docid) -> Source.fromBytes(doc.source().originalBytes())
        );

        withLuceneIndex(mapperService, iw -> iw.addDocument(doc.rootDoc()), ir -> {

            LeafReaderContext ctx = ir.leaves().get(0);
            LeafStoredFieldsLookup storedFields = lookup.getLeafSearchLookup(ctx).fields();
            storedFields.setDocument(0);

            DocumentLeafReader reader = new DocumentLeafReader(doc.rootDoc(), Collections.emptyMap());

            LeafStoredFieldsLookup indexStoredFields = lookup.getLeafSearchLookup(reader.getContext()).fields();
            indexStoredFields.setDocument(0);

            // compare index and search time stored fields
            assertThat(storedFields.get("field").getValues(), equalTo(indexStoredFields.get("field").getValues()));
        });
    }

    public final void testNullInput() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        if (allowsNullValues()) {
            ParsedDocument doc = mapper.parse(source(b -> b.nullField("field")));
            assertThat(doc.docs().get(0).getFields("field"), empty());
            assertThat(doc.docs().get(0).getFields("_field_names"), empty());
        } else {
            expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.nullField("field"))));
        }

        assertWarnings(getParseMinimalWarnings());
    }

    protected boolean allowsNullValues() {
        return true;
    }

    public final void testMinimalIsInvalidInRoutingPath() throws IOException {
        MapperService mapper = createMapperService(fieldMapping(this::minimalMapping));
        try {
            IndexSettings settings = createIndexSettings(
                IndexVersion.current(),
                Settings.builder()
                    .put(IndexSettings.MODE.getKey(), "time_series")
                    .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "field")
                    .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2021-04-28T00:00:00Z")
                    .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2021-04-29T00:00:00Z")
                    .build()
            );
            Exception e = expectThrows(IllegalArgumentException.class, () -> mapper.documentMapper().validate(settings, false));
            assertThat(e.getMessage(), equalTo(minimalIsInvalidRoutingPathErrorMessage(mapper.mappingLookup().getMapper("field"))));
        } finally {
            assertParseMinimalWarnings();
        }
    }

    protected String minimalIsInvalidRoutingPathErrorMessage(Mapper mapper) {
        if (mapper instanceof FieldMapper fieldMapper && fieldMapper.fieldType().isDimension() == false) {
            return "All fields that match routing_path must be configured with [time_series_dimension: true] "
                + "or flattened fields with a list of dimensions in [time_series_dimensions] and "
                + "without the [script] parameter. ["
                + mapper.fullPath()
                + "] was not a dimension.";
        }
        return "All fields that match routing_path must be configured with [time_series_dimension: true] "
            + "or flattened fields with a list of dimensions in [time_series_dimensions] and "
            + "without the [script] parameter. ["
            + mapper.fullPath()
            + "] was ["
            + mapper.typeName()
            + "].";
    }

    public record SyntheticSourceExample(
        CheckedConsumer<XContentBuilder, IOException> inputValue,
        CheckedConsumer<XContentBuilder, IOException> expectedForSyntheticSource,
        CheckedConsumer<XContentBuilder, IOException> mapping
    ) {
        public SyntheticSourceExample(Object inputValue, Object result, CheckedConsumer<XContentBuilder, IOException> mapping) {
            this(b -> b.value(inputValue), b -> b.value(result), mapping);
        }

        public void buildInput(XContentBuilder b) throws IOException {
            b.field("field");
            inputValue.accept(b);
        }

        public void buildInputArray(XContentBuilder b, int elementCount) throws IOException {
            b.startArray("field");
            for (int i = 0; i < elementCount; i++) {
                inputValue.accept(b);
            }
            b.endArray();
        }

        private String expected() throws IOException {
            return expectedWithKey("field");
        }

        private String expectedWithKey(String key) throws IOException {
            XContentBuilder b = JsonXContent.contentBuilder().startObject().field(key);
            expectedForSyntheticSource.accept(b);
            return Strings.toString(b.endObject());
        }
    }

    public record SyntheticSourceInvalidExample(Matcher<String> error, CheckedConsumer<XContentBuilder, IOException> mapping) {}

    public interface SyntheticSourceSupport {
        /**
         * @return True if synthetic source support is implemented to exactly store the source
         *         without modifications.
         */
        default boolean preservesExactSource() {
            return false;
        }

        default boolean ignoreAbove() {
            return false;
        }

        /**
         * @return true when the field enforces single-value semantics (ie. {@code doc_values.multi_value: false}). In such cases, a doc
         * with more than one value for the field is rejected at parse time and {@link #example} must only produce single-valued documents.
         */
        default boolean enforcesSingleValue() {
            return false;
        }

        /**
         * @return true when the index mode for this test is strictly columnar,
         * meaning multi-value fields preserve insertion order and duplicates.
         */
        default boolean isColumnar() {
            return false;
        }

        /**
         * Examples that should work when source is generated from doc values.
         */
        SyntheticSourceExample example(int maxValues) throws IOException;

        /**
         * Examples of mappings that should be rejected when source is configured to
         * be loaded from doc values.
         */
        List<SyntheticSourceInvalidExample> invalidExample() throws IOException;
    }

    protected abstract SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed);

    protected SyntheticSourceSupport syntheticSourceSupportColumnar(boolean ignoreMalformed) {
        return syntheticSourceSupport(ignoreMalformed);
    }

    public final void testSyntheticSource() throws IOException {
        boolean isColumnar = randomBoolean();
        boolean ignoreMalformed = shouldUseIgnoreMalformed();
        var support = isColumnar ? syntheticSourceSupportColumnar(ignoreMalformed) : syntheticSourceSupport(ignoreMalformed);
        assertSyntheticSource(support.example(5), support.isColumnar());
    }

    public final void testSyntheticSourceWithTranslogSnapshot() throws IOException {
        boolean isColumnar = randomBoolean();
        boolean ignoreMalformed = shouldUseIgnoreMalformed();
        var support = isColumnar ? syntheticSourceSupportColumnar(ignoreMalformed) : syntheticSourceSupport(ignoreMalformed);
        assertSyntheticSourceWithTranslogSnapshot(support, true);
        assertSyntheticSourceWithTranslogSnapshot(support, false);
    }

    public void testSyntheticSourceIgnoreMalformedExamples() throws IOException {
        assumeTrue("type doesn't support ignore_malformed", supportsIgnoreMalformed());
        // We need to call this in order to hit the assumption inside so that
        // it tells us when field supports ignore_malformed but doesn't support it together with synthetic source.
        // E.g. `assumeFalse(ignoreMalformed)`
        syntheticSourceSupport(true);

        for (ExampleMalformedValue v : exampleMalformedValues()) {
            CheckedConsumer<XContentBuilder, IOException> mapping = b -> {
                v.mapping.accept(b);
                b.field("ignore_malformed", true);
            };
            assertSyntheticSource(new SyntheticSourceExample(v.value, v.value, mapping), false);
        }
    }

    /**
     * Tests that synthetic source with ignore_malformed works correctly using stored fields, which is the storage format used by indices
     * created before {@link IndexVersions#STORE_IGNORED_MALFORMED_IN_BINARY_DOC_VALUES}.
     */
    public void testSyntheticSourceIgnoreMalformedExamplesUsingStoredFields() throws IOException {
        assumeTrue("type doesn't support ignore_malformed", supportsIgnoreMalformed());
        syntheticSourceSupport(true);

        IndexVersion oldVersion = IndexVersionUtils.randomPreviousCompatibleVersion(
            IndexVersions.STORE_IGNORED_MALFORMED_IN_BINARY_DOC_VALUES
        );
        var settings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();
        for (ExampleMalformedValue v : exampleMalformedValues()) {
            CheckedConsumer<XContentBuilder, IOException> mapping = b -> {
                v.mapping.accept(b);
                b.field("ignore_malformed", true);
            };
            SyntheticSourceExample example = new SyntheticSourceExample(v.value, v.value, mapping);
            DocumentMapper mapper = createMapperService(oldVersion, settings, () -> true, mapping(b -> {
                b.startObject("field");
                example.mapping().accept(b);
                b.endObject();
            })).documentMapper();
            assertThat(syntheticSource(mapper, example::buildInput), equalTo(example.expected()));
        }
    }

    private void assertSyntheticSource(SyntheticSourceExample example, boolean isColumnar) throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            example.mapping().accept(b);
            b.endObject();
        }), isColumnar).documentMapper();
        assertThat(syntheticSource(mapper, example::buildInput), equalTo(example.expected()));
        assertThat(
            syntheticSource(mapper, new SourceFilter(new String[] { "field" }, null), example::buildInput),
            equalTo(example.expected())
        );
        assertThat(syntheticSource(mapper, new SourceFilter(null, new String[] { "field" }), example::buildInput), equalTo("{}"));
    }

    private void assertSyntheticSourceWithTranslogSnapshot(SyntheticSourceSupport support, boolean doIndexSort) throws IOException {
        var firstExample = support.example(1);
        int maxDocs = randomIntBetween(20, 50);
        var settingsBuilder = Settings.builder().put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true);
        if (support.isColumnar()) {
            settingsBuilder.put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName());
        } else {
            settingsBuilder.put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC);
        }
        var settings = settingsBuilder.build();
        var mapperService = createMapperService(getVersion(), settings, () -> true, mapping(b -> {
            b.startObject("field");
            firstExample.mapping().accept(b);
            b.endObject();
        }));
        var docMapper = mapperService.documentMapper();
        try (var directory = newDirectory()) {
            List<SyntheticSourceExample> examples = new ArrayList<>();
            IndexWriterConfig config = newIndexWriterConfig(random(), new StandardAnalyzer());
            config.setIndexSort(new Sort(new SortField("sort", SortField.Type.LONG)));
            try (var iw = new RandomIndexWriter(random(), directory, config)) {
                for (int seqNo = 0; seqNo < maxDocs; seqNo++) {
                    var example = support.example(randomIntBetween(1, 5));
                    examples.add(example);
                    var doc = docMapper.parse(source(example::buildInput));
                    assertNull(doc.dynamicMappingsUpdate());
                    doc.updateSeqID(seqNo, 1);
                    doc.version().setLongValue(0);
                    if (doIndexSort) {
                        doc.rootDoc().add(new NumericDocValuesField("sort", randomLong()));
                    }
                    iw.addDocuments(doc.docs());
                    if (frequently()) {
                        iw.flush();
                    }
                }
            }
            try (var indexReader = wrapInMockESDirectoryReader(DirectoryReader.open(directory))) {
                int start = randomBoolean() ? 0 : randomIntBetween(1, maxDocs - 10);
                var snapshot = new LuceneSyntheticSourceChangesSnapshot(
                    mapperService,
                    new Engine.Searcher(
                        "recovery",
                        indexReader,
                        new BM25Similarity(),
                        null,
                        new UsageTrackingQueryCachingPolicy(),
                        () -> {}
                    ),
                    randomIntBetween(1, maxDocs),
                    randomLongBetween(0, ByteSizeValue.ofBytes(Integer.MAX_VALUE).getBytes()),
                    start,
                    maxDocs,
                    true,
                    randomBoolean(),
                    RecoverySettings.DEFAULT_MAX_PRELOADED_SOURCE_SIZE.getBytes(),
                    NoopCircuitBreaker.INSTANCE
                );
                for (int i = start; i < maxDocs; i++) {
                    var example = examples.get(i);
                    var op = snapshot.next();
                    if (op instanceof Translog.Index opIndex) {
                        assertThat(opIndex.source().utf8ToString(), equalTo(example.expected()));
                    }
                }
            }
        }
    }

    protected boolean supportsEmptyInputArray() {
        return true;
    }

    public final void testSupportsParsingObject() throws IOException {
        DocumentMapper mapper = createMapperService(fieldMapping(this::minimalMapping)).documentMapper();
        FieldMapper fieldMapper = (FieldMapper) mapper.mappers().getMapper("field");
        if (fieldMapper.supportsParsingObject()) {
            Object sampleValueForDocument = getSampleObjectForDocument();
            assertThat(sampleValueForDocument, instanceOf(Map.class));
            SourceToParse source = source(builder -> {
                builder.field("field");
                builder.value(sampleValueForDocument);
            });
            ParsedDocument doc = mapper.parse(source);
            assertNotNull(doc);
        } else {
            expectThrows(Exception.class, () -> mapper.parse(source(b -> {
                b.startObject("field");
                b.endObject();
            })));
        }
        assertParseMinimalWarnings();
    }

    public final void testSyntheticSourceMany() throws IOException {
        boolean ignoreMalformed = shouldUseIgnoreMalformed();
        int maxValues = randomBoolean() ? 1 : 5;
        boolean isColumnar = randomBoolean();
        SyntheticSourceSupport support = isColumnar
            ? syntheticSourceSupportColumnar(ignoreMalformed)
            : syntheticSourceSupport(ignoreMalformed);
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            support.example(maxValues).mapping().accept(b);
            b.endObject();
        }), support.isColumnar()).documentMapper();
        int count = between(2, 1000);
        String[] expected = new String[count];
        try (Directory directory = newDirectory()) {
            try (
                RandomIndexWriter iw = new RandomIndexWriter(
                    random(),
                    directory,
                    LuceneTestCase.newIndexWriterConfig(random(), new MockAnalyzer(random())).setMergePolicy(NoMergePolicy.INSTANCE)
                )
            ) {
                for (int i = 0; i < count; i++) {
                    if (rarely() && supportsEmptyInputArray()) {
                        expected[i] = support.preservesExactSource() ? "{\"field\":[]}" : "{}";
                        iw.addDocument(mapper.parse(source(b -> b.startArray("field").endArray())).rootDoc());
                        continue;
                    }
                    SyntheticSourceExample example = support.example(maxValues);
                    expected[i] = example.expected();
                    iw.addDocument(mapper.parse(source(example::buildInput)).rootDoc());
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                int i = 0;
                SourceLoader loader = mapper.mappers().newSourceLoader(null, SourceFieldMetrics.NOOP, null);
                StoredFieldLoader storedFieldLoader = loader.requiredStoredFields().isEmpty()
                    ? StoredFieldLoader.empty()
                    : StoredFieldLoader.create(false, loader.requiredStoredFields());
                for (LeafReaderContext leaf : reader.leaves()) {
                    int[] docIds = IntStream.range(0, leaf.reader().maxDoc()).toArray();
                    SourceLoader.Leaf sourceLoaderLeaf = loader.leaf(leaf, docIds);
                    LeafStoredFieldLoader storedLeaf = storedFieldLoader.getLoader(leaf, docIds);
                    for (int docId : docIds) {
                        storedLeaf.advanceTo(docId);
                        String source = sourceLoaderLeaf.source(storedLeaf, docId).internalSourceRef().utf8ToString();
                        assertThat("doc " + docId, source, equalTo(expected[i++]));
                    }
                }
            }
        }
    }

    public final void testNoSyntheticSourceForScript() throws IOException {
        // Fetch the ingest script support to eagerly assumeFalse if the mapper doesn't support ingest scripts
        ingestScriptSupport();
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            minimalMapping(b);
            b.field("script", randomBoolean() ? "empty" : "non-empty");
            b.endObject();
        })).documentMapper();
        assertThat(syntheticSource(mapper, b -> {}), equalTo("{}"));
    }

    public final void testSyntheticSourceInObject() throws IOException {
        boolean ignoreMalformed = shouldUseIgnoreMalformed();
        boolean isColumnar = randomBoolean();
        SyntheticSourceSupport support = isColumnar
            ? syntheticSourceSupportColumnar(ignoreMalformed)
            : syntheticSourceSupport(ignoreMalformed);
        SyntheticSourceExample syntheticSourceExample = support.example(5);
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("obj").startObject("properties").startObject("field");
            syntheticSourceExample.mapping().accept(b);
            b.endObject().endObject().endObject();
        }), support.isColumnar()).documentMapper();
        if (support.isColumnar()) {
            // In columnar mode, subobjects are disabled at root so obj.field is stored with a flat key
            String flatExpected = syntheticSourceExample.expectedWithKey("obj.field");
            assertThat(syntheticSource(mapper, b -> {
                b.startObject("obj");
                syntheticSourceExample.buildInput(b);
                b.endObject();
            }), equalTo(flatExpected));

            assertThat(syntheticSource(mapper, new SourceFilter(new String[] { "obj.field" }, null), b -> {
                b.startObject("obj");
                syntheticSourceExample.buildInput(b);
                b.endObject();
            }), equalTo(flatExpected));

            assertThat(syntheticSource(mapper, new SourceFilter(null, new String[] { "obj.field" }), b -> {
                b.startObject("obj");
                syntheticSourceExample.buildInput(b);
                b.endObject();
            }), equalTo("{}"));
        } else {
            assertThat(syntheticSource(mapper, b -> {
                b.startObject("obj");
                syntheticSourceExample.buildInput(b);
                b.endObject();
            }), equalTo("{\"obj\":" + syntheticSourceExample.expected() + "}"));

            assertThat(syntheticSource(mapper, new SourceFilter(new String[] { "obj.field" }, null), b -> {
                b.startObject("obj");
                syntheticSourceExample.buildInput(b);
                b.endObject();
            }), equalTo("{\"obj\":" + syntheticSourceExample.expected() + "}"));

            assertThat(syntheticSource(mapper, new SourceFilter(null, new String[] { "obj.field" }), b -> {
                b.startObject("obj");
                syntheticSourceExample.buildInput(b);
                b.endObject();
            }), equalTo("{}"));
        }
    }

    public final void testSyntheticEmptyList() throws IOException {
        assumeTrue("Field does not support [] as input", supportsEmptyInputArray());
        boolean ignoreMalformed = shouldUseIgnoreMalformed();
        boolean isColumnar = randomBoolean();
        SyntheticSourceSupport support = isColumnar
            ? syntheticSourceSupportColumnar(ignoreMalformed)
            : syntheticSourceSupport(ignoreMalformed);
        SyntheticSourceExample syntheticSourceExample = support.example(5);
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            syntheticSourceExample.mapping().accept(b);
            b.endObject();
        }), support.isColumnar()).documentMapper();

        var expected = support.preservesExactSource() ? "{\"field\":[]}" : "{}";
        assertThat(syntheticSource(mapper, b -> b.startArray("field").endArray()), equalTo(expected));
    }

    protected boolean shouldUseIgnoreMalformed() {
        // 5% of test runs use ignore_malformed
        return supportsIgnoreMalformed() && randomDouble() <= 0.05;
    }

    public final void testSyntheticEmptyListNoDocValuesLoader() throws IOException {
        assumeTrue("Field does not support [] as input", supportsEmptyInputArray());
        assertNoDocValueLoader(b -> b.startArray("field").endArray());
    }

    public final void testEmptyDocumentNoDocValueLoader() throws IOException {
        assumeFalse("Field will add values even if no fields are supplied", addsValueWhenNotSupplied());
        assertNoDocValueLoader(b -> {});
    }

    protected boolean addsValueWhenNotSupplied() {
        return false;
    }

    private void assertNoDocValueLoader(CheckedConsumer<XContentBuilder, IOException> doc) throws IOException {
        boolean ignoreMalformed = supportsIgnoreMalformed() ? rarely() : false;
        SyntheticSourceExample syntheticSourceExample = syntheticSourceSupport(ignoreMalformed).example(5);
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            syntheticSourceExample.mapping().accept(b);
            b.endObject();
        })).documentMapper();
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            iw.addDocument(mapper.parse(source(doc)).rootDoc());
            iw.close();
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                LeafReader leafReader = getOnlyLeafReader(reader);
                SourceLoader.SyntheticFieldLoader fieldLoader = ((FieldMapper) mapper.mapping().getRoot().getMapper("field"))
                    .syntheticFieldLoader();
                /*
                 * null means "there are no values for this field, don't call me".
                 * Empty fields are common enough that we need to make sure this
                 * optimization kicks in.
                 */
                assertThat(fieldLoader.docValuesLoader(leafReader, new int[] { 0 }), nullValue());
            }
        }
    }

    public final void testSyntheticSourceInvalid() throws IOException {
        boolean ignoreMalformed = shouldUseIgnoreMalformed();
        boolean isColumnar = randomBoolean();
        SyntheticSourceSupport support = isColumnar
            ? syntheticSourceSupportColumnar(ignoreMalformed)
            : syntheticSourceSupport(ignoreMalformed);
        List<SyntheticSourceInvalidExample> examples = new ArrayList<>(support.invalidExample());
        for (SyntheticSourceInvalidExample example : examples) {
            Exception e = expectThrows(
                IllegalArgumentException.class,
                example.toString(),
                () -> createSytheticSourceMapperService(mapping(b -> {
                    b.startObject("field");
                    example.mapping.accept(b);
                    b.endObject();
                }), support.isColumnar())
            );
            assertThat(e.getMessage(), example.error);
        }
    }

    public final void testSyntheticSourceInNestedObject() throws IOException {
        boolean ignoreMalformed = shouldUseIgnoreMalformed();
        SyntheticSourceExample syntheticSourceExample = syntheticSourceSupport(ignoreMalformed).example(5);
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("obj").field("type", "nested").startObject("properties").startObject("field");
            syntheticSourceExample.mapping().accept(b);
            b.endObject().endObject().endObject();
        })).documentMapper();
        assertThat(syntheticSource(mapper, b -> {
            b.startObject("obj");
            syntheticSourceExample.buildInput(b);
            b.endObject();
        }), equalTo("{\"obj\":" + syntheticSourceExample.expected() + "}"));

        assertThat(syntheticSource(mapper, new SourceFilter(new String[] { "obj.field" }, null), b -> {
            b.startObject("obj");
            syntheticSourceExample.buildInput(b);
            b.endObject();
        }), equalTo("{\"obj\":" + syntheticSourceExample.expected() + "}"));

        assertThat(syntheticSource(mapper, new SourceFilter(null, new String[] { "obj.field" }), b -> {
            b.startObject("obj");
            syntheticSourceExample.buildInput(b);
            b.endObject();
        }), equalTo("{\"obj\":{}}"));

        assertThat(syntheticSource(mapper, new SourceFilter(null, new String[] { "obj" }), b -> {
            b.startObject("obj");
            syntheticSourceExample.buildInput(b);
            b.endObject();
        }), equalTo("{}"));
    }

    protected SyntheticSourceSupport syntheticSourceSupportForKeepTests(boolean ignoreMalformed, Mapper.SourceKeepMode keepMode) {
        return syntheticSourceSupport(ignoreMalformed);
    }

    public void testSyntheticSourceKeepNone() throws IOException {
        SyntheticSourceExample example = syntheticSourceSupportForKeepTests(shouldUseIgnoreMalformed(), Mapper.SourceKeepMode.NONE).example(
            1
        );
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            b.field("synthetic_source_keep", "none");
            example.mapping().accept(b);
            b.endObject();
        })).documentMapper();
        assertThat(syntheticSource(mapper, example::buildInput), equalTo(example.expected()));
    }

    public void testSyntheticSourceKeepAll() throws IOException {
        SyntheticSourceExample example = syntheticSourceSupportForKeepTests(shouldUseIgnoreMalformed(), Mapper.SourceKeepMode.ALL).example(
            1
        );
        DocumentMapper mapperAll = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            b.field("synthetic_source_keep", "all");
            example.mapping().accept(b);
            b.endObject();
        })).documentMapper();

        var builder = XContentFactory.jsonBuilder();
        builder.startObject();
        example.buildInput(builder);
        builder.endObject();
        String expected = Strings.toString(builder);
        assertThat(syntheticSource(mapperAll, example::buildInput), equalTo(expected));
    }

    public void testSyntheticSourceKeepArrays() throws IOException {
        SyntheticSourceSupport support = syntheticSourceSupportForKeepTests(shouldUseIgnoreMalformed(), Mapper.SourceKeepMode.ARRAYS);
        assumeFalse("multi_value: false rejects documents with more than one value", support.enforcesSingleValue());
        SyntheticSourceExample example = support.example(1);
        DocumentMapper mapperAll = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            b.field("synthetic_source_keep", randomSyntheticSourceKeep());
            example.mapping().accept(b);
            b.endObject();
        })).documentMapper();

        int elementCount = randomIntBetween(2, 5);
        CheckedConsumer<XContentBuilder, IOException> buildInput = (XContentBuilder builder) -> {
            example.buildInputArray(builder, elementCount);
        };

        var builder = XContentFactory.jsonBuilder();
        builder.startObject();
        buildInput.accept(builder);
        builder.endObject();
        String expected = Strings.toString(builder);
        String actual = syntheticSource(mapperAll, buildInput);
        assertThat(actual, equalTo(expected));
    }

    protected boolean supportsBulkLongBlockReading() {
        return false;
    }

    protected boolean supportsBulkIntBlockReading() {
        return false;
    }

    protected boolean supportsBulkDoubleBlockReading() {
        return false;
    }

    protected Object[] getThreeSampleValues() {
        return new Object[] { 1L, 2L, 3L };
    }

    protected Object[] getThreeEncodedSampleValues() {
        return getThreeSampleValues();
    }

    /**
     * Whether {@link #testRangeQueryOnIndexSortFieldWithNestedDocs} applies to the field, by default if the field can be the primary
     * index sort field. Override it for a field type that can be sorted but cannot be tested with three ordered
     * {@link #getThreeSampleValues()} and range queries.
     */
    protected boolean supportsIndexSortRangeTest() throws IOException {
        return canBeIndexSortField();
    }

    private boolean canBeIndexSortField() throws IOException {
        final Settings settings = Settings.builder().put("index.sort.field", "field").build();
        try {
            final MapperService mapperService = createMapperService(settings, fieldMapping(this::minimalMapping));
            assertParseMinimalWarnings();
            final Sort indexSort = new IndexSortConfig(mapperService.getIndexSettings()).buildIndexSort(
                mapperService::fieldType,
                (ft, searchLookup) -> ft.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "")).build(null, null)
            );
            new IndexWriterConfig(null).setIndexSort(indexSort);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * The mappings of the field used by the index sort range query test. Override it to test the variants that change how the field
     * is indexed, such as with and without points.
     */
    protected List<CheckedConsumer<XContentBuilder, IOException>> fieldMappingsForIndexSortRangeTest() {
        return List.of(this::minimalMapping);
    }

    public void testRangeQueryOnIndexSortFieldWithNestedDocs() throws IOException {
        assumeTrue("the index sort range test applies to the field type", supportsIndexSortRangeTest());
        final Object[] values = getThreeSampleValues();
        final List<CheckedConsumer<XContentBuilder, IOException>> fieldMappings = fieldMappingsForIndexSortRangeTest();
        for (final String order : List.of("asc", "desc")) {
            for (int variant = 0; variant < fieldMappings.size(); variant++) {
                assertRangeQueryOnIndexSortFieldWithNestedDocs(
                    values,
                    order,
                    fieldMappings.get(variant),
                    "order=" + order + " mapping=" + variant
                );
            }
        }
    }

    private void assertRangeQueryOnIndexSortFieldWithNestedDocs(
        Object[] values,
        String order,
        CheckedConsumer<XContentBuilder, IOException> fieldMapping,
        String description
    ) throws IOException {
        final Settings settings = Settings.builder()
            .put("index.sort.field", "field")
            .put("index.sort.order", order)
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), randomBoolean())
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("field");
            fieldMapping.accept(b);
            b.endObject();
            b.startObject("block_id").field("type", "integer").field("store", true).endObject();
            b.startObject("tags").field("type", "nested");
            b.startObject("properties").startObject("k").field("type", "keyword").endObject().endObject();
            b.endObject();
        }));
        assertParseMinimalWarnings();
        final Sort indexSort = new IndexSortConfig(mapperService.getIndexSettings()).buildIndexSort(
            mapperService::fieldType,
            (ft, searchLookup) -> ft.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "")).build(null, null)
        );
        final IndexWriterConfig config = new IndexWriterConfig(null).setParentField(Engine.ROOT_DOC_FIELD_NAME).setIndexSort(indexSort);
        final Object[] blockValues = { values[0], null, values[1], values[2] };
        final int[] children = { 1, 1, 1, 2 };
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, config)) {
            for (int block = 0; block < blockValues.length; block++) {
                final int id = block;
                writer.addDocuments(mapperService.documentMapper().parse(source(Integer.toString(id), b -> {
                    if (blockValues[id] != null) {
                        b.field("field", blockValues[id]);
                    }
                    b.field("block_id", id);
                    b.startArray("tags");
                    for (int child = 0; child < children[id]; child++) {
                        b.startObject().field("k", "a").endObject();
                    }
                    b.endArray();
                }, null)).docs());
                if (rarely()) {
                    writer.flush();
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                final IndexSearcher searcher = newSearcher(reader);
                final SearchExecutionContext context = createSearchExecutionContext(mapperService, searcher);
                assertEquals(description, Set.of(2), blockIdsInRange(searcher, context, values[1], values[1]));
                assertEquals(description, Set.of(0, 2, 3), blockIdsInRange(searcher, context, values[0], values[2]));
            }
        }
    }

    private static Set<Integer> blockIdsInRange(IndexSearcher searcher, SearchExecutionContext context, Object lower, Object upper)
        throws IOException {
        final Query rootDocsInRange = new BooleanQuery.Builder().add(
            new RangeQueryBuilder("field").gte(lower).lte(upper).toQuery(context),
            BooleanClause.Occur.FILTER
        ).add(Queries.newNonNestedFilter(IndexVersion.current()), BooleanClause.Occur.FILTER).build();
        final Set<Integer> ids = new TreeSet<>();
        for (final ScoreDoc hit : searcher.search(rootDocsInRange, Integer.MAX_VALUE).scoreDocs) {
            ids.add(searcher.storedFields().document(hit.doc).getField("block_id").numericValue().intValue());
        }
        assertEquals("count must match the hits", ids.size(), searcher.count(rootDocsInRange));
        return ids;
    }

    public void testSingletonIntBulkBlockReading() throws IOException {
        assumeTrue("field type supports bulk singleton int reading", supportsBulkIntBlockReading());
        testSingletonBulkBlockReading(columnAtATimeReader -> (AbstractNumericBlockLoader.Singleton) columnAtATimeReader);
    }

    public void testSingletonLongBulkBlockReading() throws IOException {
        assumeTrue("field type supports bulk singleton long reading", supportsBulkLongBlockReading());
        testSingletonBulkBlockReading(columnAtATimeReader -> (AbstractNumericBlockLoader.Singleton) columnAtATimeReader);
    }

    public void testSingletonDoubleBulkBlockReading() throws IOException {
        assumeTrue("field type supports bulk singleton double reading", supportsBulkDoubleBlockReading());
        testSingletonBulkBlockReading(columnAtATimeReader -> (AbstractNumericBlockLoader.Singleton) columnAtATimeReader);
    }

    private void testSingletonBulkBlockReading(Function<BlockLoader.ColumnAtATimeReader, BlockDocValuesReader> readerCast)
        throws IOException {
        assumeTrue("field type supports bulk singleton long reading", supportsBulkLongBlockReading());
        var settings = indexSettings(IndexVersion.current(), 1, 1).put("index.mode", "logsdb").build();
        var mapperService = createMapperService(settings, fieldMapping(this::minimalMapping));
        var mapper = mapperService.documentMapper();
        var mockBlockContext = mock(MappedFieldType.BlockLoaderContext.class);
        when(mockBlockContext.fieldExtractPreference()).thenReturn(MappedFieldType.FieldExtractPreference.DOC_VALUES);
        IndexMetadata indexMetadata = new IndexMetadata.Builder("index").settings(settings).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockBlockContext.indexSettings()).thenReturn(indexSettings);

        var sampleValuesForIndexing = getThreeSampleValues();
        var expectedSampleValues = getThreeEncodedSampleValues();
        {
            // Dense
            CheckedConsumer<RandomIndexWriter, IOException> builder = iw -> {
                for (int i = 0; i < 3; i++) {
                    var value = sampleValuesForIndexing[i];
                    var doc = mapper.parse(source(b -> b.field("@timestamp", 1L).field("field", "" + value))).rootDoc();
                    iw.addDocument(doc);
                }
                iw.forceMerge(1);
            };
            CheckedConsumer<DirectoryReader, IOException> test = reader -> {
                assertThat(reader.leaves(), hasSize(1));
                assertThat(reader.numDocs(), equalTo(3));
                LeafReaderContext context = reader.leaves().get(0);
                var blockLoader = mapperService.fieldType("field").blockLoader(mockBlockContext);
                CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));

                try (BlockDocValuesReader columnReader = readerCast.apply(blockLoader.columnAtATimeReader(context).apply(breaker))) {
                    assertThat(
                        ((BlockDocValuesReader.NumericDocValuesAccessor) columnReader).numericDocValues(),
                        instanceOf(BlockLoader.OptionalColumnAtATimeReader.class)
                    );
                    var docBlock = TestBlock.docs(IntStream.range(0, 3).toArray());
                    var block = (TestBlock) columnReader.read(TestBlock.factory(), docBlock, 0, randomBoolean());
                    for (int i = 0; i < block.size(); i++) {
                        assertThat(block.get(i), equalTo(expectedSampleValues[i]));
                    }
                }
            };
            withLuceneIndex(mapperService, builder, test);
        }
        {
            // Sparse
            CheckedConsumer<RandomIndexWriter, IOException> builder = iw -> {
                var doc = mapper.parse(source(b -> b.field("@timestamp", 1L).field("field", "" + sampleValuesForIndexing[0]))).rootDoc();
                iw.addDocument(doc);
                doc = mapper.parse(source(b -> b.field("@timestamp", 1L))).rootDoc();
                iw.addDocument(doc);
                doc = mapper.parse(source(b -> b.field("@timestamp", 1L).field("field", "" + sampleValuesForIndexing[2]))).rootDoc();
                iw.addDocument(doc);
                iw.forceMerge(1);
            };
            CheckedConsumer<DirectoryReader, IOException> test = reader -> {
                assertThat(reader.leaves(), hasSize(1));
                assertThat(reader.numDocs(), equalTo(3));
                LeafReaderContext context = reader.leaves().get(0);
                var blockLoader = mapperService.fieldType("field").blockLoader(mockBlockContext);
                CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
                try (BlockDocValuesReader columnReader = readerCast.apply(blockLoader.columnAtATimeReader(context).apply(breaker))) {
                    var docBlock = TestBlock.docs(IntStream.range(0, 3).toArray());
                    var block = (TestBlock) columnReader.read(TestBlock.factory(), docBlock, 0, false);
                    assertThat(block.get(0), equalTo(expectedSampleValues[0]));
                    assertThat(block.get(1), nullValue());
                    assertThat(block.get(2), equalTo(expectedSampleValues[2]));
                }

                try (BlockDocValuesReader columnReader = readerCast.apply(blockLoader.columnAtATimeReader(context).apply(breaker))) {
                    var docBlock = TestBlock.docs(0, 2);
                    var numeric = ((BlockDocValuesReader.NumericDocValuesAccessor) columnReader).numericDocValues();
                    assertThat(numeric, instanceOf(BlockLoader.OptionalColumnAtATimeReader.class));
                    var directReader = (BlockLoader.OptionalColumnAtATimeReader) numeric;
                    boolean toInt = supportsBulkIntBlockReading();
                    assertNull(directReader.tryRead(TestBlock.factory(), docBlock, 0, false, null, toInt, false));
                    var block = (TestBlock) directReader.tryRead(TestBlock.factory(), docBlock, 0, true, null, toInt, false);
                    assertNotNull(block);
                    assertThat(block.get(0), equalTo(expectedSampleValues[0]));
                    assertThat(block.get(1), equalTo(expectedSampleValues[2]));
                }
            };
            withLuceneIndex(mapperService, builder, test);
        }
        {
            // Multi-value
            CheckedConsumer<RandomIndexWriter, IOException> builder = iw -> {
                var doc = mapper.parse(source(b -> b.field("@timestamp", 1L).field("field", "" + sampleValuesForIndexing[0]))).rootDoc();
                iw.addDocument(doc);
                doc = mapper.parse(
                    source(
                        b -> b.field("@timestamp", 1L)
                            .field("field", List.of("" + sampleValuesForIndexing[0], "" + sampleValuesForIndexing[1]))
                    )
                ).rootDoc();
                iw.addDocument(doc);
                doc = mapper.parse(source(b -> b.field("@timestamp", 1L).field("field", "" + sampleValuesForIndexing[2]))).rootDoc();
                iw.addDocument(doc);
                iw.forceMerge(1);
            };
            CheckedConsumer<DirectoryReader, IOException> test = reader -> {
                assertThat(reader.leaves(), hasSize(1));
                assertThat(reader.numDocs(), equalTo(3));
                LeafReaderContext context = reader.leaves().get(0);
                var blockLoader = mapperService.fieldType("field").blockLoader(mockBlockContext);
                CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
                try (BlockLoader.ColumnAtATimeReader columnReader = blockLoader.columnAtATimeReader(context).apply(breaker)) {
                    var docBlock = TestBlock.docs(IntStream.range(0, 3).toArray());
                    var block = (TestBlock) columnReader.read(TestBlock.factory(), docBlock, 0, false);
                    assertThat(block.get(0), equalTo(expectedSampleValues[0]));
                    assertThat(block.get(1), equalTo(List.of(expectedSampleValues[0], expectedSampleValues[1])));
                    assertThat(block.get(2), equalTo(expectedSampleValues[2]));
                }
            };
            withLuceneIndex(mapperService, builder, test);
        }
    }

    public void testSupportedIndexVersions() throws IOException {
        Set<IndexVersion> supportedVersions = getSupportedVersions();
        for (int i = 0; i < Math.min(supportedVersions.size(), 100); i++) {
            IndexVersion indexVersion = randomFrom(supportedVersions);
            try {
                MapperService mapperService = createMapperService(indexVersion, fieldMapping(this::minimalMapping));
            } catch (MapperException e) {
                fail(e, "failed on version=%s msg=%s", indexVersion, e.getMessage());
            }
            assertWarningsForIndexVersion(indexVersion);
        }
    }

    public void testUnsupportedIndexVersions() {
        Set<IndexVersion> unsupportedVersions = getUnsupportedVersions();
        for (int i = 0; i < Math.min(unsupportedVersions.size(), 100); i++) {
            IndexVersion indexVersion = randomFrom(unsupportedVersions);

            expectThrows(MapperException.class, () -> {
                MapperService mapperService = createMapperService(indexVersion, fieldMapping(this::minimalMapping));
            });
        }
    }

    protected String randomSyntheticSourceKeep() {
        return randomFrom("all", "arrays");
    }

    @Override
    protected final <T> T compileScript(Script script, ScriptContext<T> context) {
        return ingestScriptSupport().compileScript(script, context);
    }

    protected abstract IngestScriptSupport ingestScriptSupport();

    protected abstract class IngestScriptSupport {
        private <T> T compileScript(Script script, ScriptContext<T> context) {
            switch (script.getIdOrCode()) {
                case "empty":
                    return context.factoryClazz.cast(emptyFieldScript());
                case "non-empty":
                    return context.factoryClazz.cast(nonEmptyFieldScript());
                default:
                    return compileOtherScript(script, context);
            }
        }

        protected <T> T compileOtherScript(Script script, ScriptContext<T> context) {
            throw new UnsupportedOperationException("Unknown script " + script.getIdOrCode());
        }

        /**
         * Create a script that can be run to produce no values for this
         * field or return {@link Optional#empty()} to signal that this
         * field doesn't support fields scripts.
         */
        protected abstract ScriptFactory emptyFieldScript();

        /**
         * Create a script that can be run to produce some value value for this
         * field or return {@link Optional#empty()} to signal that this
         * field doesn't support fields scripts.
         */
        protected abstract ScriptFactory nonEmptyFieldScript();
    }

    /**
     * Return a list of scenarios where sorts on this field should or should not produce
     * competitive iterators.  Field types that do not support sorting should return an
     * empty List.
     */
    protected abstract List<SortShortcutSupport> getSortShortcutSupport();

    private static Consumer<DocIdSetIterator> checkNotNull(boolean supportsShortcut) {
        if (supportsShortcut) {
            return Assert::assertNotNull;
        } else {
            return Assert::assertNull;
        }
    }

    public record SortShortcutSupport(
        IndexVersion indexVersion,
        Settings settings,
        String fieldname,
        CheckedConsumer<XContentBuilder, IOException> fieldMapping,
        CheckedConsumer<XContentBuilder, IOException> additionalMappings,
        CheckedConsumer<XContentBuilder, IOException> document,
        Consumer<DocIdSetIterator> competitiveIteratorCheck
    ) {
        public SortShortcutSupport(
            CheckedConsumer<XContentBuilder, IOException> mappings,
            CheckedConsumer<XContentBuilder, IOException> document,
            boolean supportsShortcut
        ) {
            this(IndexVersion.current(), SETTINGS, "field", mappings, b -> {}, document, checkNotNull(supportsShortcut));
        }

        public SortShortcutSupport(
            IndexVersion indexVersion,
            CheckedConsumer<XContentBuilder, IOException> mappings,
            CheckedConsumer<XContentBuilder, IOException> document,
            boolean supportsShortcut
        ) {
            this(indexVersion, SETTINGS, "field", mappings, b -> {}, document, checkNotNull(supportsShortcut));
        }
    }

    public final void testSortShortcuts() throws IOException {
        List<SortShortcutSupport> tests = getSortShortcutSupport();
        if (tests == null || tests.isEmpty()) {
            MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
            MappedFieldType ft = mapperService.fieldType("field");
            expectThrows(IllegalArgumentException.class, () -> {
                ft.fielddataBuilder(
                    new FieldDataContext(
                        "",
                        mapperService.getIndexSettings(),
                        () -> null,
                        Set::of,
                        () -> false,
                        MappedFieldType.FielddataOperation.SEARCH
                    )
                ).build(null, null).sortField(false, IndexVersion.current(), null, MultiValueMode.MIN, null, false);
            });
        } else {
            for (SortShortcutSupport sortShortcutSupport : tests) {
                MapperService mapperService = createMapperService(
                    sortShortcutSupport.indexVersion(),
                    sortShortcutSupport.settings,
                    () -> true
                );
                merge(mapperService, mapping(b -> {
                    b.startObject(sortShortcutSupport.fieldname);
                    sortShortcutSupport.fieldMapping.accept(b);
                    b.endObject();
                    sortShortcutSupport.additionalMappings.accept(b);
                }));
                withLuceneIndex(mapperService, iw -> {
                    iw.addDocument(
                        mapperService.documentParser()
                            .parseDocument(source(sortShortcutSupport.document()), mapperService.mappingLookup())
                            .rootDoc()
                    );
                }, reader -> {
                    IndexSearcher searcher = newSearcher(reader);
                    MappedFieldType ft = mapperService.fieldType(sortShortcutSupport.fieldname);
                    SortField sortField = ft.fielddataBuilder(new FieldDataContext("", mapperService.getIndexSettings(), () -> {
                        throw new UnsupportedOperationException();
                    }, Set::of, () -> false, MappedFieldType.FielddataOperation.SEARCH))
                        .build(null, null)
                        .sortField(false, getVersion(), null, MultiValueMode.MIN, null, false);
                    var comparator = sortField.getComparator(1, Pruning.GREATER_THAN_OR_EQUAL_TO);
                    var leafComparator = comparator.getLeafComparator(searcher.getLeafContexts().getFirst());
                    leafComparator.setHitsThresholdReached();
                    leafComparator.setBottom(0);
                    sortShortcutSupport.competitiveIteratorCheck.accept(leafComparator.competitiveIterator());
                });
            }
        }
        assertParseMinimalWarnings();
    }

    protected boolean supportsDocValuesSkippers() {
        return true;
    }

    public void testDocValuesSkippers() throws IOException {
        assumeTrue("Mapper does not support doc values skippers", supportsDocValuesSkippers());

        IndexVersion preSkipperVersion = IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.STANDARD_INDEXES_USE_SKIPPERS);
        IndexVersion withSkipperVersion = IndexVersions.STANDARD_INDEXES_USE_SKIPPERS;

        Settings skippersDisabled = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), false).build();
        Settings skippersEnabled = Settings.builder().put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true).build();

        {
            MapperService mapperService = createMapperService(preSkipperVersion, fieldMapping(b -> {
                minimalMapping(b);
                b.field("doc_values", true);
                b.field("index", false);
            }));
            assertThat(mapperService.fieldType("field").indexType(), equalTo(IndexType.docValuesOnly()));
        }

        {
            MapperService mapperService = createMapperService(withSkipperVersion, skippersEnabled, fieldMapping(b -> {
                minimalMapping(b);
                b.field("doc_values", true);
                b.field("index", false);
            }));
            assertThat(mapperService.fieldType("field").indexType(), equalTo(IndexType.skippers()));
        }

        {
            MapperService mapperService = createMapperService(withSkipperVersion, skippersDisabled, fieldMapping(b -> {
                minimalMapping(b);
                b.field("doc_values", true);
                b.field("index", false);
            }));
            assertThat(mapperService.fieldType("field").indexType(), equalTo(IndexType.docValuesOnly()));
        }

        Settings statelessSkipperDefault = Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
        IndexVersion statelessNoSkipperVersion = IndexVersionUtils.randomPreviousCompatibleVersion(
            IndexVersions.STANDARD_INDEXES_USE_SKIPPERS
        );
        {
            MapperService mapperService = createMapperService(statelessNoSkipperVersion, statelessSkipperDefault, fieldMapping(b -> {
                minimalMapping(b);
                b.field("doc_values", true);
                b.field("index", false);
            }));
            assertThat(mapperService.fieldType("field").indexType(), equalTo(IndexType.docValuesOnly()));
        }

        Settings statelessSkipperTSDB = Settings.builder()
            .put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true)
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "foo")
            .build();
        IndexVersion statelessSkipperVersion = IndexVersions.STATELESS_SKIPPERS_ENABLED_FOR_TSDB;
        {
            MapperService mapperService = createMapperService(statelessSkipperVersion, statelessSkipperTSDB, fieldMapping(b -> {
                minimalMapping(b);
                b.field("doc_values", true);
                b.field("index", false);
            }));
            assertThat(mapperService.fieldType("field").indexType(), equalTo(IndexType.skippers()));
        }

        Settings statelessSkipperEnabled = Settings.builder()
            .put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true)
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .build();
        {
            MapperService mapperService = createMapperService(statelessSkipperVersion, statelessSkipperEnabled, fieldMapping(b -> {
                minimalMapping(b);
                b.field("doc_values", true);
                b.field("index", false);
            }));
            assertThat(mapperService.fieldType("field").indexType(), equalTo(IndexType.skippers()));
        }
    }

    public void testTimeSeriesSkippersHonorIndexAndDocValues() throws IOException {
        assumeTrue("Mapper does not support doc values skippers", supportsDocValuesSkippers());

        final Settings settings = Settings.builder()
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dim")
            .build();
        for (boolean indexed : new boolean[] { true, false }) {
            for (boolean docValues : new boolean[] { true, false }) {
                final MapperService mapperService = createMapperService(IndexVersion.current(), settings, fieldMapping(b -> {
                    minimalMapping(b);
                    b.field("index", indexed);
                    b.field("doc_values", docValues);
                }));
                final IndexType indexType = mapperService.fieldType("field").indexType();
                final String description = "index=" + indexed + ", doc_values=" + docValues + ", resolved=" + indexType;
                assertThat(description, indexType.hasDenseIndex(), equalTo(indexed));
                assertThat(description, indexType.hasDocValues(), equalTo(docValues));
            }
        }
    }

    /**
     * Whether this mapper exposes the {@code doc_values.multi_value} sub-parameter. Override and return {@code true} for mappers that
     * participate in single-value enforcement; also override {@link #expectedDocValuesTypeForMultiValueFalse()} to declare the Lucene
     * doc-values type produced when {@code multi_value=false}.
     */
    protected boolean supportsMultiValueParameter() {
        return false;
    }

    /**
     * The Lucene {@link DocValuesType} produced for a field mapped with {@code multi_value=false}. Override when
     * {@link #supportsMultiValueParameter()} returns {@code true}.
     * <p>
     * {@code multi_value=false} fields always use the multi-valued sortable Lucene types ({@code SORTED_NUMERIC} / {@code SORTED_SET})
     * so that index sorting works correctly at segment-merge time. Single-valuedness is enforced at parse time instead.
     */
    protected DocValuesType expectedDocValuesTypeForMultiValueFalse() {
        throw new UnsupportedOperationException(
            "Override expectedDocValuesTypeForMultiValueFalse() when supportsMultiValueParameter() returns true"
        );
    }

    public void testMultiValueFalseAcceptsSingleValue() throws Exception {
        assumeTrue("supports doc_values multi_value parameter", supportsMultiValueParameter());
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("multi_value", false);
        }));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", getSampleValueForDocument())));
        assertEquals(1, doc.rootDoc().getFields("field").stream().filter(f -> f.fieldType().docValuesType() != DocValuesType.NONE).count());
    }

    public void testMultiValueFalseRejectsArray() throws Exception {
        assumeTrue("supports doc_values multi_value parameter", supportsMultiValueParameter());
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("multi_value", false);
        }));
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", getSampleValueForDocument(), getSampleValueForDocument())))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    public void testMultiValueFalseDocValuesType() throws Exception {
        assumeTrue("supports doc_values multi_value parameter", supportsMultiValueParameter());
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("multi_value", false);
        }));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", getSampleValueForDocument())));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertFalse("expected at least one indexable field for [field]", fields.isEmpty());
        boolean hasDocValuesField = false;
        for (IndexableField f : fields) {
            DocValuesType dvType = f.fieldType().docValuesType();
            if (dvType != DocValuesType.NONE) {
                hasDocValuesField = true;
                assertEquals(
                    "multi_value=false must use the sortable multi-valued doc values type",
                    expectedDocValuesTypeForMultiValueFalse(),
                    dvType
                );
            }
        }
        assertTrue("expected a doc values field for [field]", hasDocValuesField);
    }

    /**
     * Verifies the block loader read path for a field mapped with {@code doc_values.multi_value: false}. The on-disk doc-values
     * format is the same as for multi-valued fields (single-valuedness is enforced at parse time only), but the block loader must
     * still return correct results for single-valued documents.
     *
     * <p>For field types whose default mapping also supports column-at-a-time doc-values loading we assert that the two mappings produce
     * identical blocks, including {@code null} for the sparse middle document. For field types whose default mapping uses source-based
     * row-stride loading (e.g. {@code text}) the column-at-a-time path is only enabled by {@code multi_value: false}; in that case we
     * only verify the structural invariant: docs 0 and 2 are non-null, doc 1 is null.
     */
    public void testMultiValueFalseBlockLoader() throws IOException {
        assumeTrue("supports doc_values multi_value parameter", supportsMultiValueParameter());

        // getSampleValueForDocument() is deterministic for most types, so a single call is enough.
        Object sample = getSampleValueForDocument();

        MapperService mvFalse = createMapperService(
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build(),
            fieldMapping(b -> {
                minimalMapping(b);
                b.field("multi_value", false);
            })
        );
        MapperService defaults = createMapperService(fieldMapping(this::minimalMapping));

        Object[] mvFalseBlock = loadThreeDocs(mvFalse, sample);
        assumeTrue("field must support column-at-a-time doc-values loading", mvFalseBlock != null);
        Object[] defaultBlock = loadThreeDocs(defaults, sample);

        if (defaultBlock != null) {
            // Both mappings support column-at-a-time: assert identical encoded values.
            assertThat(mvFalseBlock[0], equalTo(defaultBlock[0]));
            assertThat(mvFalseBlock[1], nullValue());          // sparse / unset middle document
            assertThat(mvFalseBlock[2], equalTo(defaultBlock[2]));
        } else {
            // Default mapping reads from source (no doc-values); multi_value:false adds doc-values, enabling the
            // column-at-a-time path. Verify the structural invariant: present docs are non-null, sparse is null.
            assertNotNull(mvFalseBlock[0]);
            assertThat(mvFalseBlock[1], nullValue());          // sparse / unset middle document
            assertNotNull(mvFalseBlock[2]);
        }
    }

    /**
     * With {@code multi_value=false} and {@code on_failure=ignore}, the diverted second value is still in {@code _source}, but block
     * loaders must not return it. {@link MappedFieldType#isStaticallySingleValued()} relies on that.
     */
    public void testMultiValueFalseOnFailureIgnoreBlockLoaderSeesOneValue() throws IOException {
        assumeTrue("supports doc_values multi_value parameter", supportsMultiValueParameter());
        assertDivertedValueIsNotLoaded(getSampleValueForDocument());
    }

    /**
     * Indexes {@code sample} twice into a field with {@code multi_value=false} and {@code on_failure=ignore}, and checks that block
     * loaders return the same single value as for a document that holds it once. It runs for every source mode that allows
     * {@code multi_value=false} and every field extract preference. Mapper tests that do not run
     * {@link #testMultiValueFalseOnFailureIgnoreBlockLoaderSeesOneValue} can call it directly.
     */
    protected final void assertDivertedValueIsNotLoaded(Object sample) throws IOException {
        for (SourceFieldMapper.Mode sourceMode : IndexMode.COLUMNAR.supportedSourceModes()) {
            for (MappedFieldType.FieldExtractPreference preference : BlockLoaderTestCase.PREFERENCES) {
                var params = new BlockLoaderTestCase.Params(IndexMode.COLUMNAR, sourceMode, preference);
                MapperService mapperService = createMapperService(
                    BlockLoaderTestCase.getSettingsForParams(params).build(),
                    fieldMapping(b -> {
                        minimalMapping(b);
                        b.field("multi_value", false);
                        b.field("on_failure", "ignore");
                    })
                );
                // The second value is diverted: it is accepted, and it is not in the doc values or the stored fields.
                Object diverted = loadSingleDocument(mapperService, params, b -> b.array("field", sample, sample));
                Object once = loadSingleDocument(mapperService, params, b -> b.field("field", sample));
                String message = "source mode " + sourceMode + ", preference " + preference;
                assertNotNull(message + ": a value that is held once must load", once);
                assertThat(message + ": a value that is held once is not a list", once instanceof List, equalTo(false));
                assertThat(message + ": a diverted value must not load", diverted, equalTo(once));
            }
        }
    }

    /**
     * An index-time script can emit multiple values, even if the {@code multi_value} param is false, so a scripted field is not
     * statically single-valued. Call it from a mapper test whose mapper accepts {@code script}, with the id of a script it compiles.
     */
    protected final void assertScriptedFieldIsNotStaticallySingleValued(String script) throws IOException {
        Settings columnar = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService plain = createMapperService(columnar, fieldMapping(b -> {
            minimalMapping(b);
            b.field("multi_value", false);
        }));
        assertTrue(plain.mappingLookup().getFieldType("field").isStaticallySingleValued());

        MapperService scripted = createMapperService(columnar, fieldMapping(b -> {
            minimalMapping(b);
            b.field("script", script);
            b.field("multi_value", false);
        }));
        assertFalse(scripted.mappingLookup().getFieldType("field").isStaticallySingleValued());
    }

    private Object loadSingleDocument(
        MapperService mapperService,
        BlockLoaderTestCase.Params params,
        CheckedConsumer<XContentBuilder, IOException> document
    ) throws IOException {
        Object[] loaded = new Object[1];
        BlockLoaderTestRunner runner = new BlockLoaderTestRunner(params).mapperService(mapperService)
            .breaker(newLimitedBreaker(BlockLoaderTestCase.TEST_BREAKER_SIZE))
            .fieldName("field")
            .matcher((expected, actual) -> loaded[0] = actual);
        runner.document(mapperService.documentMapper().parse(source(document)));
        runner.run(null);
        return loaded[0];
    }

    /**
     * A {@code null} with no {@code null_value} configured is silently discarded and does not consume the single-value slot,
     * so {@code [null, value]} is treated identically to {@code [value]} — no multi-value violation. Asserts the
     * null-token exemption in {@link FieldMapper#shouldEnforceSingleValue(org.elasticsearch.xcontent.XContentParser.Token)}
     * across all mapper types that support {@code multi_value=false}.
     */
    public void testMultiValueFalseAcceptsNullThenValue() throws Exception {
        assumeTrue("supports doc_values multi_value parameter", supportsMultiValueParameter());
        assumeTrue("mapper must accept null values", allowsNullValues());
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("multi_value", false);
        }));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("field").nullValue().value(getSampleValueForDocument()).endArray()));
        assertThat("null discarded: no multi_value violation", doc.rootDoc().getFields("_ignored"), empty());
        assertThat("non-null value must be indexed", doc.rootDoc().getFields("field"), not(empty()));
    }

    /**
     * Mirror of {@link #testMultiValueFalseAcceptsNullThenValue} with the order reversed: first value is non-null, second is null.
     */
    public void testMultiValueFalseAcceptsValueThenNull() throws Exception {
        assumeTrue("supports doc_values multi_value parameter", supportsMultiValueParameter());
        assumeTrue("mapper must accept null values", allowsNullValues());
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("multi_value", false);
        }));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("field").value(getSampleValueForDocument()).nullValue().endArray()));
        assertThat("null discarded: no multi_value violation", doc.rootDoc().getFields("_ignored"), empty());
        assertThat("non-null value must be indexed", doc.rootDoc().getFields("field"), not(empty()));
    }

    /**
     * Whether this mapper exposes the {@code doc_values.nullability} sub-parameter. Override and return {@code true} for mappers that
     * participate in required-field enforcement (ie. expose {@code isNullable()}).
     */
    protected boolean supportsNullabilityParameter() {
        return false;
    }

    public void testNullabilityFalseAcceptsValue() throws Exception {
        assumeTrue("supports doc_values nullability parameter", supportsNullabilityParameter());
        DocumentMapper mapper = createColumnarModeDocumentMapper(nullabilityFalseMapping());
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", getSampleValueForDocument())));
        assertNotNull(doc.rootDoc().getField("field"));
    }

    public void testNullabilityFalseAcceptsArrayWithValue() throws Exception {
        assumeTrue("supports doc_values nullability parameter", supportsNullabilityParameter());
        DocumentMapper mapper = createColumnarModeDocumentMapper(nullabilityFalseMapping());
        // A single non-null element satisfies the requirement even when other elements are null.
        ParsedDocument doc = mapper.parse(
            source(b -> { b.startArray("field").value(getSampleValueForDocument()).nullValue().endArray(); })
        );
        assertNotNull(doc.rootDoc().getField("field"));
    }

    public void testNullabilityFalseRejectsNull() throws Exception {
        assertNullabilityFalseRejects(b -> b.nullField("field"));
    }

    public void testNullabilityFalseRejectsNullArray() throws Exception {
        assertNullabilityFalseRejects(b -> b.startArray("field").nullValue().endArray());
    }

    public void testNullabilityFalseRejectsMissingField() throws Exception {
        assertNullabilityFalseRejects(b -> b.field("other", "value"));
    }

    public void testNullabilityFalseRejectsEmptyDocument() throws Exception {
        // Exercises the empty-document short-circuit ({}) which bypasses field parsing but must still reach enforcement.
        assertNullabilityFalseRejects(b -> {});
    }

    private void assertNullabilityFalseRejects(CheckedConsumer<XContentBuilder, IOException> document) throws Exception {
        assumeTrue("supports doc_values nullability parameter", supportsNullabilityParameter());
        DocumentMapper mapper = createColumnarModeDocumentMapper(nullabilityFalseMapping());
        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(document)));
        assertThat(e.getMessage(), containsString("configured with [nullability=false] but no value was provided"));
    }

    private XContentBuilder nullabilityFalseMapping() throws IOException {
        return fieldMapping(b -> {
            minimalMapping(b);
            b.field("nullability", false);
        });
    }

    /**
     * Whether this mapper exposes the {@code doc_values.on_failure} sub-parameter. Override and return {@code true} for mappers that
     * participate in single-value or nullability enforcement and support {@code on_failure: ignore} — i.e. those that also override
     * {@link #supportsMultiValueParameter()} or {@link #supportsNullabilityParameter()}.
     */
    protected boolean supportsOnFailureParameter() {
        return false;
    }

    private void assumeOnFailureIgnoreSupported() {
        assumeTrue("supports doc_values on_failure parameter", supportsOnFailureParameter());
    }

    private XContentBuilder onFailureIgnoreMapping(String enforcedParameter) throws IOException {
        return fieldMapping(b -> {
            minimalMapping(b);
            b.field(enforcedParameter, false).field("on_failure", "ignore");
        });
    }

    /**
     * With {@code multi_value: false, on_failure: ignore}, a document containing multiple values for the field is accepted instead of
     * rejected: the first value goes to the primary doc-values column, extras are redirected to the {@code ._on_failure} sidecar (or
     * {@code _ignored_source} for FALLBACK loaders), and the field name is recorded in {@code _ignored}.
     */
    public void testOnFailureIgnoreAcceptsMultipleValues() throws Exception {
        assumeOnFailureIgnoreSupported();
        assumeTrue("supports doc_values multi_value parameter", supportsMultiValueParameter());
        DocumentMapper mapper = createColumnarModeDocumentMapper(onFailureIgnoreMapping("multi_value"));
        Object sample = getSampleValueForDocument();
        ParsedDocument doc = mapper.parse(source(b -> b.array("field", sample, sample)));
        assertEquals(
            "exactly one doc-values entry must be written for the primary column",
            1,
            doc.rootDoc().getFields("field").stream().filter(f -> f.fieldType().docValuesType() != DocValuesType.NONE).count()
        );
        assertThat(
            "field must be recorded in _ignored",
            TermVectorsService.getValues(doc.rootDoc().getFields("_ignored")),
            contains("field")
        );
        assertViolatingValueCaptured(mapper, doc);
    }

    /**
     * Negative control for {@link #testOnFailureIgnoreAcceptsMultipleValues}: a single value must not write anything to the
     * {@code ._on_failure} sidecar, and the field must not appear in {@code _ignored}.
     */
    public void testOnFailureIgnoreDoesNotAffectSingleValuedDocument() throws Exception {
        assumeOnFailureIgnoreSupported();
        assumeTrue("supports doc_values multi_value parameter", supportsMultiValueParameter());
        DocumentMapper mapper = createColumnarModeDocumentMapper(onFailureIgnoreMapping("multi_value"));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", getSampleValueForDocument())));
        assertThat(
            "no _ignored entry for a single-valued document",
            doc.rootDoc().getFields("_ignored").stream().noneMatch(f -> "field".equals(f.stringValue())),
            equalTo(true)
        );
        assertThat(
            "._on_failure column must be empty for a single-valued document",
            doc.rootDoc().getFields(OnFailureStoredValues.name("field")),
            empty()
        );
    }

    /**
     * With {@code nullability: false, on_failure: ignore}, a document that omits the required field is accepted (field recorded in
     * {@code _ignored}) rather than rejected. Exercises the empty-document short-circuit in
     * {@link DocumentParserContext#enforceRequiredFields()}.
     */
    public void testOnFailureIgnoreAcceptsMissingRequiredField() throws Exception {
        assumeOnFailureIgnoreSupported();
        assumeTrue("supports doc_values nullability parameter", supportsNullabilityParameter());
        DocumentMapper mapper = createColumnarModeDocumentMapper(onFailureIgnoreMapping("nullability"));
        ParsedDocument doc = mapper.parse(source(b -> {}));
        assertThat(
            "field must be recorded in _ignored when nullability violation is ignored",
            TermVectorsService.getValues(doc.rootDoc().getFields("_ignored")),
            contains("field")
        );
    }

    /**
     * With {@code nullability: false, on_failure: ignore}, a document that provides {@code null} for the required field is accepted
     * (field recorded in {@code _ignored}) rather than rejected.
     */
    public void testOnFailureIgnoreAcceptsNullForRequiredField() throws Exception {
        assumeOnFailureIgnoreSupported();
        assumeTrue("supports doc_values nullability parameter", supportsNullabilityParameter());
        DocumentMapper mapper = createColumnarModeDocumentMapper(onFailureIgnoreMapping("nullability"));
        ParsedDocument doc = mapper.parse(source(b -> b.nullField("field")));
        assertThat(
            "field must be recorded in _ignored when nullability violation is ignored",
            TermVectorsService.getValues(doc.rootDoc().getFields("_ignored")),
            contains("field")
        );
    }

    /**
     * Asserts that a value that violated {@code multi_value: false, on_failure: ignore} was captured in the appropriate storage
     * location. For fields with a native synthetic source, the extra value lands in the {@code ._on_failure} sidecar column; for
     * fields with a FALLBACK synthetic source, it is captured in {@code _ignored_source} instead.
     */
    private void assertViolatingValueCaptured(DocumentMapper mapper, ParsedDocument doc) {
        FieldMapper fieldMapper = (FieldMapper) mapper.mappers().getMapper("field");
        if (fieldMapper.onFailureColumnEnabled()) {
            assertThat(doc.rootDoc().getFields(OnFailureStoredValues.name("field")), not(empty()));
        } else {
            // FALLBACK synthetic source has no composite loader; the violating value is captured in
            // _ignored_source rather than the sidecar column.
            assertThat(doc.rootDoc().getFields(IgnoredSourceFieldMapper.NAME), not(empty()));
        }
    }

    /**
     * Indexes three documents — {@code [sample, <empty>, sample]} — force-merges to one segment, and loads the field's block via the
     * column-at-a-time reader with {@link MappedFieldType.FieldExtractPreference#DOC_VALUES}. Returns the three loaded values, or
     * {@code null} when the field type has no column-at-a-time reader (e.g. source-only loaders), so the caller can skip via
     * {@code assumeTrue}.
     */
    private Object[] loadThreeDocs(MapperService mapperService, Object sample) throws IOException {
        DocumentMapper mapper = mapperService.documentMapper();
        Object[] result = new Object[3];
        boolean[] supported = { true };
        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(mapper.parse(source(b -> b.field("field", sample))).rootDoc());
            iw.addDocument(mapper.parse(source(b -> {})).rootDoc());
            iw.addDocument(mapper.parse(source(b -> b.field("field", sample))).rootDoc());
            iw.forceMerge(1);
        }, reader -> {
            assertThat(reader.leaves(), hasSize(1));
            LeafReaderContext ctx = reader.leaves().get(0);
            BlockLoader blockLoader = mapperService.fieldType("field")
                .blockLoader(new DummyBlockLoaderContext.MapperServiceBlockLoaderContext(mapperService) {
                    @Override
                    public MappedFieldType.FieldExtractPreference fieldExtractPreference() {
                        return MappedFieldType.FieldExtractPreference.DOC_VALUES;
                    }
                });
            var columnReaderSource = blockLoader.columnAtATimeReader(ctx);
            if (columnReaderSource == null) {
                supported[0] = false;
                return;
            }
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            try (BlockLoader.ColumnAtATimeReader columnReader = columnReaderSource.apply(breaker)) {
                TestBlock block = (TestBlock) columnReader.read(TestBlock.factory(), TestBlock.docs(0, 1, 2), 0, false);
                assertThat(block.size(), equalTo(3));
                result[0] = block.get(0);
                result[1] = block.get(1);
                result[2] = block.get(2);
            }
        });
        return supported[0] ? result : null;
    }
}
