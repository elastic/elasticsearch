/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.core.LowerCaseFilter;
import org.apache.lucene.analysis.core.WhitespaceTokenizer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.tests.analysis.MockLowerCaseFilter;
import org.apache.lucene.tests.analysis.MockTokenizer;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.CharFilterFactory;
import org.elasticsearch.index.analysis.CustomAnalyzer;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.analysis.LowercaseNormalizer;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.analysis.PreConfiguredTokenFilter;
import org.elasticsearch.index.analysis.TokenFilterFactory;
import org.elasticsearch.index.analysis.TokenizerFactory;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.termvectors.TermVectorsService;
import org.elasticsearch.indices.analysis.AnalysisModule;
import org.elasticsearch.plugins.AnalysisPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.script.StringFieldScript;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentGenerator;
import org.elasticsearch.xcontent.XContentType;
import org.hamcrest.Matchers;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.lucene.tests.analysis.BaseTokenStreamTestCase.assertTokenStreamContents;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class KeywordFieldMapperTests extends MapperTestCase {

    /**
     * Creates a copy of the lowercase token filter which we use for testing merge errors.
     */
    public static class MockAnalysisPlugin extends Plugin implements AnalysisPlugin {
        @Override
        public List<PreConfiguredTokenFilter> getPreConfiguredTokenFilters() {
            return singletonList(PreConfiguredTokenFilter.singleton("mock_other_lowercase", true, MockLowerCaseFilter::new));
        }

        @Override
        public Map<String, AnalysisModule.AnalysisProvider<TokenizerFactory>> getTokenizers() {
            return singletonMap(
                "keyword",
                (indexSettings, environment, name, settings) -> TokenizerFactory.newFactory(
                    name,
                    () -> new MockTokenizer(MockTokenizer.KEYWORD, false)
                )
            );
        }
    }

    @Override
    protected Object getSampleValueForDocument() {
        return "value";
    }

    public final void testExistsQueryDocValuesDisabled() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("doc_values", false);
            if (randomBoolean()) {
                b.field("norms", false);
            }
        }));
        assertExistsQuery(mapperService);
        assertParseMinimalWarnings();
    }

    public final void testExistsQueryDocValuesDisabledWithNorms() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("doc_values", false);
            b.field("norms", true);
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
    protected Collection<? extends Plugin> getPlugins() {
        return singletonList(new MockAnalysisPlugin());
    }

    @Override
    protected IndexAnalyzers createIndexAnalyzers(IndexSettings indexSettings) {
        return IndexAnalyzers.of(
            Map.of("default", new NamedAnalyzer("default", AnalyzerScope.INDEX, new StandardAnalyzer())),
            Map.ofEntries(
                Map.entry("lowercase", new NamedAnalyzer("lowercase", AnalyzerScope.INDEX, new LowercaseNormalizer())),
                Map.entry("other_lowercase", new NamedAnalyzer("other_lowercase", AnalyzerScope.INDEX, new LowercaseNormalizer())),
                Map.entry("default", new NamedAnalyzer("default", AnalyzerScope.INDEX, new LowercaseNormalizer()))
            ),
            Map.of(
                "lowercase",
                new NamedAnalyzer(
                    "lowercase",
                    AnalyzerScope.INDEX,
                    new CustomAnalyzer(
                        TokenizerFactory.newFactory("lowercase", WhitespaceTokenizer::new),
                        new CharFilterFactory[0],
                        new TokenFilterFactory[] { new TokenFilterFactory() {

                            @Override
                            public String name() {
                                return "lowercase";
                            }

                            @Override
                            public TokenStream create(TokenStream tokenStream) {
                                return new LowerCaseFilter(tokenStream);
                            }

                            @Override
                            public Object sharingKey() {
                                return this;
                            }
                        } }
                    )
                )
            )
        );
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", "keyword");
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
        checker.registerConflictCheck("index_options", b -> b.field("index_options", "freqs"));
        checker.registerConflictCheck("null_value", b -> b.field("null_value", "foo"));
        checker.registerConflictCheck("similarity", b -> b.field("similarity", "boolean"));
        checker.registerConflictCheck("normalizer", b -> b.field("normalizer", "lowercase"));

        checker.registerUpdateCheck(
            "eager_global_ordinals",
            b -> b.field("eager_global_ordinals", true),
            m -> assertTrue(m.fieldType().eagerGlobalOrdinals())
        );
        checker.registerUpdateCheck(
            "ignore_above",
            b -> b.field("ignore_above", 256),
            m -> assertEquals(256, ((KeywordFieldMapper) m).fieldType().ignoreAbove().get())
        );
        checker.registerUpdateCheck(
            "split_queries_on_whitespace",
            b -> b.field("split_queries_on_whitespace", true),
            m -> assertEquals("_whitespace", m.fieldType().getTextSearchInfo().searchAnalyzer().name())
        );

        checker.registerConflictCheck("norms", fieldMapping(b -> {
            minimalMapping(b);
            b.field("norms", false);
        }), fieldMapping(b -> {
            minimalMapping(b);
            b.field("norms", true);
        }));
        checker.registerConflictCheck("norms", fieldMapping(b -> {
            minimalMapping(b);
            b.field("norms", true);
        }), fieldMapping(b -> {
            minimalMapping(b);
            b.field("norms", false);
        }));

        checker.registerConflictCheck("normalizer_skip_store_original_value", b -> b.field("normalizer_skip_store_original_value", true));

        registerDimensionChecks(checker);
        registerScriptChecks(checker);
    }

    public void testDefaults() throws Exception {
        XContentBuilder mapping = fieldMapping(this::minimalMapping);
        DocumentMapper mapper = createDocumentMapper(mapping);
        assertEquals(Strings.toString(mapping), mapper.mappingSource().toString());

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());

        assertEquals(new BytesRef("1234"), fields.get(0).binaryValue());
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.omitNorms(), equalTo(true));
        assertFalse(fieldType.tokenized());
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.DOCS));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.SORTED_SET, fieldType.docValuesType());
        assertSame(KeywordFieldMapper.Defaults.FIELD_TYPE, fieldType);

        // used by TermVectorsService
        assertThat(TermVectorsService.getValues(doc.rootDoc().getFields("field")), contains("1234"));
    }

    public void testDefaultsColumnarMode() throws Exception {
        XContentBuilder mapping = fieldMapping(this::minimalMapping);
        DocumentMapper mapper = createColumnarModeDocumentMapper(mapping);
        assertEquals(Strings.toString(mapping), mapper.mappingSource().toString());

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());

        IndexableField field = fields.get(0);

        var mappedFieldType = (KeywordFieldMapper.KeywordFieldType) mapper.mappers().getFieldType("field");
        assertEquals(BinaryDocValuesFormat.COLUMNAR_PAYLOAD, mappedFieldType.binaryFormat());
        assertEquals(new BytesRef("\u0001\u00051234"), field.binaryValue());

        IndexableFieldType fieldType = field.fieldType();
        assertThat(fieldType.omitNorms(), equalTo(true));
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.NONE));
        assertFalse(fieldType.stored());
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.BINARY, fieldType.docValuesType());
    }

    public void testVectordbColumnarIndexingDefaults() throws Exception {
        DocumentMapper mapper = createVectordbColumnarModeDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "value")));
        assertThat(doc.rootDoc().getFields("field"), hasSize(1));
        assertThat(doc.rootDoc().getFields("field").getFirst().fieldType().indexOptions(), equalTo(IndexOptions.NONE));
        assertThat(doc.rootDoc().getFields("field").getFirst().fieldType().docValuesType(), equalTo(DocValuesType.BINARY));

        mapper = createVectordbColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("index", true)));
        doc = mapper.parse(source(b -> b.field("field", "value")));
        assertThat(doc.rootDoc().getFields("field"), hasSize(2));
        assertTrue(doc.rootDoc().getFields("field").stream().anyMatch(field -> field.fieldType().indexOptions() == IndexOptions.DOCS));
        assertTrue(doc.rootDoc().getFields("field").stream().anyMatch(field -> field.fieldType().docValuesType() == DocValuesType.BINARY));
    }

    public void testHighCardinalityFieldType() throws Exception {
        XContentBuilder mapping = fieldMapping(b -> b.field("type", "keyword").field("index", true));
        DocumentMapper mapper = createColumnarModeDocumentMapper(mapping);

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());

        assertEquals(new BytesRef("\u0001\u00051234"), fields.get(0).binaryValue());

        assertEquals(new BytesRef("1234"), fields.get(1).binaryValue());

        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.omitNorms(), equalTo(true));
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.NONE));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.BINARY, fieldType.docValuesType());

        fieldType = fields.get(1).fieldType();
        assertThat(fieldType.omitNorms(), equalTo(true));
        assertFalse(fieldType.tokenized());
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.DOCS));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.NONE, fieldType.docValuesType());
    }

    public void testIgnoreAbove() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5)));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "elk")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        fields = doc.rootDoc().getFields("_ignored");
        assertEquals(0, fields.size());

        doc = mapper.parse(source(b -> b.field("field", "elasticsearch")));
        fields = doc.rootDoc().getFields("field");
        assertEquals(0, fields.size());

        fields = doc.rootDoc().getFields("_ignored");
        assertEquals(2, fields.size());
        assertTrue(doc.rootDoc().getFields("_ignored").stream().anyMatch(field -> "field".equals(field.stringValue())));
    }

    public void testIgnoreAboveIndexLevelSetting() throws IOException {
        // given
        final MapperService mapperService = createMapperService(
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.STANDARD.name())
                .put(IndexSettings.IGNORE_ABOVE_SETTING.getKey(), 123)
                .build(),
            mapping(b -> {
                b.startObject("field");
                b.field("type", "keyword");
                b.endObject();
            })
        );

        // when
        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");

        // then
        assertEquals(123, mapper.fieldType().ignoreAbove().get());
        assertTrue(mapper.fieldType().ignoreAbove().isSet());
    }

    public void testIgnoreAboveIndexLevelSettingIsOverriddenByFieldLevelIgnoreAboveInStandardIndices() throws IOException {
        // given
        final MapperService mapperService = createMapperService(
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.STANDARD.name())
                .put(IndexSettings.IGNORE_ABOVE_SETTING.getKey(), 123)
                .build(),
            mapping(b -> {
                b.startObject("potato");
                b.field("type", "keyword");
                b.field("ignore_above", 456);
                b.endObject();

                b.startObject("tomato");
                b.field("type", "keyword");
                b.field("ignore_above", 789);
                b.endObject();

                b.startObject("cheese");
                b.field("type", "keyword");
                b.endObject();
            })
        );

        // when
        final KeywordFieldMapper fieldMapper1 = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("potato");
        final KeywordFieldMapper fieldMapper2 = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("tomato");
        final KeywordFieldMapper fieldMapper3 = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("cheese");

        // then
        assertEquals(456, fieldMapper1.fieldType().ignoreAbove().get());
        assertTrue(fieldMapper1.fieldType().ignoreAbove().isSet());

        assertEquals(789, fieldMapper2.fieldType().ignoreAbove().get());
        assertTrue(fieldMapper2.fieldType().ignoreAbove().isSet());

        assertEquals(123, fieldMapper3.fieldType().ignoreAbove().get());
        assertTrue(fieldMapper3.fieldType().ignoreAbove().isSet());
    }

    public void testIgnoreAboveIndexLevelSettingIsOverriddenByFieldLevelIgnoreAboveInLogsdbIndices() throws IOException {
        // given
        final MapperService mapperService = createMapperService(
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name())
                .put(IndexSettings.IGNORE_ABOVE_SETTING.getKey(), 123)
                .build(),
            mapping(b -> {
                b.startObject("potato");
                b.field("type", "keyword");
                b.field("ignore_above", 456);
                b.endObject();

                b.startObject("tomato");
                b.field("type", "keyword");
                b.field("ignore_above", 789);
                b.endObject();

                b.startObject("cheese");
                b.field("type", "keyword");
                b.endObject();
            })
        );

        // when
        final KeywordFieldMapper fieldMapper1 = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("potato");
        final KeywordFieldMapper fieldMapper2 = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("tomato");
        final KeywordFieldMapper fieldMapper3 = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("cheese");

        // then
        assertEquals(456, fieldMapper1.fieldType().ignoreAbove().get());
        assertTrue(fieldMapper1.fieldType().ignoreAbove().isSet());

        assertEquals(789, fieldMapper2.fieldType().ignoreAbove().get());
        assertTrue(fieldMapper2.fieldType().ignoreAbove().isSet());

        assertEquals(123, fieldMapper3.fieldType().ignoreAbove().get());
        assertTrue(fieldMapper3.fieldType().ignoreAbove().isSet());
    }

    public void testNullValue() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument doc = mapper.parse(source(b -> b.nullField("field")));
        assertThat(doc.rootDoc().getFields("field"), empty());

        mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("null_value", "uri")));
        doc = mapper.parse(source(b -> {}));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(0, fields.size());
        doc = mapper.parse(source(b -> b.nullField("field")));
        fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertEquals(new BytesRef("uri"), fields.get(0).binaryValue());
    }

    public void testEnableStore() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("store", true)));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertTrue(fields.get(0).fieldType().stored());
    }

    public void testDisableDocValues() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("doc_values", false)));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertEquals(DocValuesType.NONE, fields.get(0).fieldType().docValuesType());
    }

    public void testIndexOptions() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("index_options", "freqs")));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertEquals(IndexOptions.DOCS_AND_FREQS, fields.get(0).fieldType().indexOptions());

        for (String indexOptions : Arrays.asList("positions", "offsets")) {
            MapperParsingException e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(fieldMapping(b -> b.field("type", "keyword").field("index_options", indexOptions)))
            );
            assertThat(
                e.getMessage(),
                containsString("Unknown value [" + indexOptions + "] for field [index_options] - accepted values are [docs, freqs]")
            );
        }
    }

    public void testEnableNorms() throws IOException {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> b.field("type", "keyword").field("doc_values", false).field("norms", true))
        );
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertFalse(fields.get(0).fieldType().omitNorms());

        List<IndexableField> fieldNamesFields = doc.rootDoc().getFields(FieldNamesFieldMapper.NAME);
        assertThat(fieldNamesFields, empty());
    }

    public void testDimension() throws IOException {
        // Test default setting
        MapperService mapperService = createMapperService(fieldMapping(b -> minimalMapping(b)));
        KeywordFieldMapper.KeywordFieldType ft = (KeywordFieldMapper.KeywordFieldType) mapperService.fieldType("field");
        assertFalse(ft.isDimension());

        assertDimension(true, KeywordFieldMapper.KeywordFieldType::isDimension);
        assertDimension(false, KeywordFieldMapper.KeywordFieldType::isDimension);

        assertTimeSeriesIndexing();
    }

    /**
     * Between these two versions a dimension uses a doc values skipper instead of postings. A dimension inherited from a
     * passthrough parent has only ever been resolved after the {@code index} default was, so it keeps its postings.
     */
    public void testInheritedDimensionKeepsPostingsWhereDimensionsUseSkippers() throws IOException {
        Settings settings = Settings.builder()
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "labels.*")
            .build();
        MapperService mapperService = createMapperService(IndexVersions.TIME_SERIES_DIMENSIONS_USE_SKIPPERS, settings, mapping(b -> {
            b.startObject("labels").field("type", "passthrough").field("time_series_dimension", true).field("priority", 0);
            b.startObject("properties").startObject("dim").field("type", "keyword").endObject().endObject();
            b.endObject();
        }));
        MappedFieldType ft = mapperService.fieldType("labels.dim");
        assertTrue(((KeywordFieldMapper.KeywordFieldType) ft).isDimension());
        assertThat(ft.indexType(), equalTo(IndexType.terms(true, true)));
    }

    public void testDimensionAndIgnoreAbove() throws IOException {
        DocumentMapper documentMapper = createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", true).field("ignore_above", 2048);
        }));
        KeywordFieldMapper field = (KeywordFieldMapper) documentMapper.mappers().getMapper("field");
        assertEquals(2048, field.fieldType().ignoreAbove().get());
    }

    public void testDimensionAndNormalizer() {
        Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", true).field("normalizer", "my_normalizer");
        })));
        assertThat(
            e.getCause().getMessage(),
            containsString("Field [normalizer] cannot be set in conjunction with field [time_series_dimension]")
        );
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
            b.array("field", "1234", "45678");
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
            b.array("field", "1234", "45678");
            b.field("@timestamp", Instant.now());
        }));
        assertThat(doc.docs().get(0).getFields("field"), hasSize(greaterThan(1)));
    }

    public void testKeywordFieldRejectsImmenseTermOnlyWhereLuceneLimitsIt() {
        BytesRef immense = new BytesRef(randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH + 1));

        FieldType indexed = new FieldType();
        indexed.setIndexOptions(IndexOptions.DOCS);
        indexed.setTokenized(false);
        indexed.freeze();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new KeywordFieldMapper.KeywordField("field", immense, indexed)
        );
        assertThat(e.getMessage(), containsString("immense term in field=\"field\""));

        FieldType sortedSet = new FieldType();
        sortedSet.setDocValuesType(DocValuesType.SORTED_SET);
        sortedSet.freeze();
        expectThrows(IllegalArgumentException.class, () -> new KeywordFieldMapper.KeywordField("field", immense, sortedSet));

        // Lucene has no length limit for stored fields, so these are accepted
        FieldType stored = new FieldType();
        stored.setStored(true);
        stored.freeze();
        new KeywordFieldMapper.KeywordField("field", immense, stored);
    }

    public void testDimensionExtraLongKeyword() throws IOException {
        DocumentMapper mapper = createTimeSeriesModeDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.field("time_series_dimension", true);
        }));

        Exception e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(
                source(
                    b -> b.field("field", randomAlphaOfLengthBetween(IndexWriter.MAX_TERM_LENGTH + 1, IndexWriter.MAX_TERM_LENGTH + 100))
                )
            )
        );
        assertThat(
            e.getCause().getMessage(),
            containsString(
                "Document contains at least one immense term in field=\"field\" (whose UTF8 encoding is longer than the max length 32766"
            )
        );
    }

    public void testConfigureSimilarity() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "keyword").field("similarity", "boolean")));
        MappedFieldType ft = mapperService.documentMapper().mappers().fieldTypesLookup().get("field");
        assertEquals("boolean", ft.getTextSearchInfo().similarity().name());

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, fieldMapping(b -> b.field("type", "keyword").field("similarity", "BM25")))
        );
        assertThat(e.getMessage(), containsString("Cannot update parameter [similarity] from [boolean] to [BM25]"));
    }

    public void testNormalizer() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("normalizer", "lowercase")));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "AbC")));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());

        assertEquals(new BytesRef("abc"), fields.get(0).binaryValue());
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.omitNorms(), equalTo(true));
        assertFalse(fieldType.tokenized());
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.DOCS));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.SORTED_SET, fieldType.docValuesType());
    }

    public void testNormalizerNamedDefault() throws IOException {
        // you can call a normalizer 'default' but it won't be applied unless you specifically ask for it
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("field").field("type", "keyword").endObject();
            b.startObject("field2").field("type", "keyword").field("normalizer", "default").endObject();
        }));
        ParsedDocument doc = mapper.parse(source(b -> {
            b.field("field", "FOO");
            b.field("field2", "FOO");
        }));
        assertEquals(new BytesRef("FOO"), doc.rootDoc().getField("field").binaryValue());
        assertEquals(new BytesRef("foo"), doc.rootDoc().getField("field2").binaryValue());
    }

    public void testNormalizerSyntheticSourceKeepOriginalValue() throws IOException {
        MapperService mapper = createSytheticSourceMapperService(
            fieldMapping(
                b -> b.field("type", "keyword").field("normalizer", "lowercase").field("normalizer_skip_store_original_value", false)
            )
        );
        var keywordMapper = mapper.mappingLookup().getMapper("field");
        assertThat(keywordMapper, Matchers.instanceOf(KeywordFieldMapper.class));
        assertFalse(((KeywordFieldMapper) keywordMapper).isNormalizerSkipStoreOriginalValue());

        assertEquals("{\"field\":\"AbC\"}", syntheticSource(mapper.documentMapper(), b -> b.field("field", "AbC")));

        String expected = """
            {"field":{"type":"keyword","normalizer":"lowercase","normalizer_skip_store_original_value":false}}""";
        assertThat(fieldMappingToString(mapper, "field"), equalTo(expected));
    }

    public void testNormalizerSyntheticSourceSkipStoreOriginalValue() throws IOException {
        MapperService mapper = createSytheticSourceMapperService(
            fieldMapping(
                b -> b.field("type", "keyword").field("normalizer", "lowercase").field("normalizer_skip_store_original_value", true)
            )
        );
        var keywordMapper = mapper.mappingLookup().getMapper("field");
        assertThat(keywordMapper, Matchers.instanceOf(KeywordFieldMapper.class));
        assertTrue(((KeywordFieldMapper) keywordMapper).isNormalizerSkipStoreOriginalValue());

        assertEquals("{\"field\":\"abc\"}", syntheticSource(mapper.documentMapper(), b -> b.field("field", "AbC")));

        // normalizer_skip_store_original_value is configured, but it is the same as the default value, and therefor it isn't serialized
        // (See default serializerCheck in Parameter.java)
        String expected = """
            {"field":{"type":"keyword","normalizer":"lowercase"}}""";
        assertThat(fieldMappingToString(mapper, "field"), equalTo(expected));
    }

    public void testSkipStoreOriginalValueForLowercaseNormalizer() throws IOException {
        MapperService mapper = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "keyword").field("normalizer", "lowercase"))
        );

        var keywordMapper = mapper.mappingLookup().getMapper("field");
        assertThat(keywordMapper, Matchers.instanceOf(KeywordFieldMapper.class));
        assertTrue(((KeywordFieldMapper) keywordMapper).isNormalizerSkipStoreOriginalValue());

        assertEquals("{\"field\":\"abc\"}", syntheticSource(mapper.documentMapper(), b -> b.field("field", "AbC")));
        String expected = """
            {"field":{"type":"keyword","normalizer":"lowercase"}}""";
        assertThat(fieldMappingToString(mapper, "field"), equalTo(expected));
    }

    public void testSkipStoreOriginalValueForCustomNormalizer() throws IOException {
        MapperService mapper = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "keyword").field("normalizer", "other_lowercase"))
        );

        var keywordMapper = mapper.mappingLookup().getMapper("field");
        assertThat(keywordMapper, Matchers.instanceOf(KeywordFieldMapper.class));
        assertFalse(((KeywordFieldMapper) keywordMapper).isNormalizerSkipStoreOriginalValue());

        assertEquals("{\"field\":\"AbC\"}", syntheticSource(mapper.documentMapper(), b -> b.field("field", "AbC")));
        String expected = """
            {"field":{"type":"keyword","normalizer":"other_lowercase"}}""";
        assertThat(fieldMappingToString(mapper, "field"), equalTo(expected));
    }

    public void testSkipStoreOriginalValueForCustomNormalizerOverwriteSkipStoreOriginalValue() throws IOException {
        MapperService mapper = createSytheticSourceMapperService(
            fieldMapping(
                b -> b.field("type", "keyword").field("normalizer", "other_lowercase").field("normalizer_skip_store_original_value", true)
            )
        );

        var keywordMapper = mapper.mappingLookup().getMapper("field");
        assertThat(keywordMapper, Matchers.instanceOf(KeywordFieldMapper.class));
        assertTrue(((KeywordFieldMapper) keywordMapper).isNormalizerSkipStoreOriginalValue());

        assertEquals("{\"field\":\"abc\"}", syntheticSource(mapper.documentMapper(), b -> b.field("field", "AbC")));
        String expected = """
            {"field":{"type":"keyword","normalizer":"other_lowercase","normalizer_skip_store_original_value":true}}""";
        assertThat(fieldMappingToString(mapper, "field"), equalTo(expected));
    }

    /**
     * normalizer → FALLBACK synthetic source mode. When ignore_above also fires (Malformed result),
     * FallbackPostMapper must commit the pre-capture so synthetic source can reconstruct the original value.
     */
    public void testNormalizerSyntheticSourceIgnoreAboveCommitsPrecapture() throws IOException {
        MapperService mapperService = createSytheticSourceMapperService(
            fieldMapping(
                b -> b.field("type", "keyword")
                    .field("normalizer", "lowercase")
                    .field("normalizer_skip_store_original_value", false)
                    .field("ignore_above", 5)
            )
        );
        assertEquals("{\"field\":\"AbCDef\"}", syntheticSource(mapperService.documentMapper(), b -> b.field("field", "AbCDef")));
    }

    public void testParsesKeywordNestedEmptyObjectStrict() throws IOException {
        DocumentMapper defaultMapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        DocumentParsingException ex = expectThrows(
            DocumentParsingException.class,
            () -> defaultMapper.parse(source(b -> b.startObject("field").endObject()))
        );
        assertEquals(
            "[1:11] failed to parse field [field] of type [keyword] in document with id '1'. " + "Preview of field's value: '{}'",
            ex.getMessage()
        );
    }

    public void testParsesKeywordNestedListStrict() throws IOException {
        DocumentMapper defaultMapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        DocumentParsingException ex = expectThrows(DocumentParsingException.class, () -> defaultMapper.parse(source(b -> {
            b.startArray("field");
            {
                b.startObject();
                {
                    b.startArray("array_name").value("inner_field_first").value("inner_field_second").endArray();
                }
                b.endObject();
            }
            b.endArray();
        })));
        assertEquals(
            "[1:67] failed to parse field [field] of type [keyword] in document with id '1'. "
                + "Preview of field's value: '{array_name=[inner_field_first, inner_field_second]}'",
            ex.getMessage()
        );
    }

    public void testParsesKeywordNullStrict() throws IOException {
        DocumentMapper defaultMapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        Exception e = expectThrows(
            DocumentParsingException.class,
            () -> defaultMapper.parse(source(b -> b.startObject("field").nullField("field_name").endObject()))
        );
        assertEquals(
            "[1:28] failed to parse field [field] of type [keyword] in document with id '1'. "
                + "Preview of field's value: '{field_name=null}'",
            e.getMessage()
        );
    }

    public void testUpdateNormalizer() throws IOException {
        MapperService mapperService = createMapperService(
            fieldMapping(
                b -> b.field("type", "keyword").field("normalizer", "lowercase").field("normalizer_skip_store_original_value", false)
            )
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, fieldMapping(b -> b.field("type", "keyword").field("normalizer", "other_lowercase")))
        );
        assertEquals(
            "Mapper for [field] conflicts with existing mapper:\n"
                + "\tCannot update parameter [normalizer] from [lowercase] to [other_lowercase]",
            e.getMessage()
        );
    }

    public void testSplitQueriesOnWhitespace() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("field").field("type", "keyword").endObject();
            b.startObject("field_with_normalizer");
            {
                b.field("type", "keyword");
                b.field("normalizer", "lowercase");
                b.field("split_queries_on_whitespace", true);
            }
            b.endObject();
        }));

        MappedFieldType fieldType = mapperService.fieldType("field");
        assertThat(fieldType, instanceOf(KeywordFieldMapper.KeywordFieldType.class));
        KeywordFieldMapper.KeywordFieldType ft = (KeywordFieldMapper.KeywordFieldType) fieldType;
        Analyzer a = ft.getTextSearchInfo().searchAnalyzer();
        assertTokenStreamContents(a.tokenStream("", "Hello World"), new String[] { "Hello World" });

        fieldType = mapperService.fieldType("field_with_normalizer");
        assertThat(fieldType, instanceOf(KeywordFieldMapper.KeywordFieldType.class));
        ft = (KeywordFieldMapper.KeywordFieldType) fieldType;
        assertThat(ft.getTextSearchInfo().searchAnalyzer().name(), equalTo("lowercase"));
        assertTokenStreamContents(
            ft.getTextSearchInfo().searchAnalyzer().analyzer().tokenStream("", "Hello World"),
            new String[] { "hello", "world" }
        );
        Analyzer q = ft.getTextSearchInfo().searchQuoteAnalyzer();
        assertTokenStreamContents(q.tokenStream("", "Hello World"), new String[] { "hello world" });

        mapperService = createMapperService(mapping(b -> {
            b.startObject("field").field("type", "keyword").field("split_queries_on_whitespace", true).endObject();
            b.startObject("field_with_normalizer");
            {
                b.field("type", "keyword");
                b.field("normalizer", "lowercase");
                b.field("split_queries_on_whitespace", false);
            }
            b.endObject();
        }));

        fieldType = mapperService.fieldType("field");
        assertThat(fieldType, instanceOf(KeywordFieldMapper.KeywordFieldType.class));
        ft = (KeywordFieldMapper.KeywordFieldType) fieldType;
        assertTokenStreamContents(
            ft.getTextSearchInfo().searchAnalyzer().analyzer().tokenStream("", "Hello World"),
            new String[] { "Hello", "World" }
        );

        fieldType = mapperService.fieldType("field_with_normalizer");
        assertThat(fieldType, instanceOf(KeywordFieldMapper.KeywordFieldType.class));
        ft = (KeywordFieldMapper.KeywordFieldType) fieldType;
        assertThat(ft.getTextSearchInfo().searchAnalyzer().name(), equalTo("lowercase"));
        assertTokenStreamContents(
            ft.getTextSearchInfo().searchAnalyzer().analyzer().tokenStream("", "Hello World"),
            new String[] { "hello world" }
        );
    }

    public void testScriptAndPrecludedParameters() {
        Exception e = expectThrows(MapperParsingException.class, () -> createDocumentMapper(fieldMapping(b -> {
            b.field("type", "keyword");
            b.field("script", "test");
            b.field("null_value", true);
        })));
        assertThat(e.getMessage(), equalTo("Failed to parse mapping: Field [null_value] cannot be set in conjunction with field [script]"));
    }

    @Override
    protected Object generateRandomInputValue(MappedFieldType ft) {
        return switch (between(0, 4)) {
            case 0 -> randomAlphaOfLengthBetween(1, 100);
            case 1 -> randomBoolean() ? null : randomAlphaOfLengthBetween(1, 100);
            case 2 -> randomLong();
            case 3 -> randomDouble();
            case 4 -> randomBoolean();
            default -> throw new IllegalStateException();
        };
    }

    @Override
    protected boolean dedupAfterFetch() {
        return true;
    }

    public void testDimensionInRoutingPath() throws IOException {
        MapperService mapper = createMapperService(fieldMapping(b -> b.field("type", "keyword").field("time_series_dimension", true)));
        IndexSettings settings = createIndexSettings(
            IndexVersion.current(),
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), "time_series")
                .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "field")
                .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2021-04-28T00:00:00Z")
                .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2021-04-29T00:00:00Z")
                .build()
        );
        mapper.documentMapper().validate(settings, false);  // Doesn't throw
    }

    public void testKeywordFieldUtf8LongerThan32766() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "keyword")));
        StringBuilder stringBuilder = new StringBuilder(32768);
        for (int i = 0; i < 32768; i++) {
            stringBuilder.append("a");
        }
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field", stringBuilder.toString())))
        );
        assertThat(e.getCause().getMessage(), containsString("UTF8 encoding is longer than the max length"));
    }

    /**
     * Test that we don't error on exceeding field size if field is neither indexed nor has doc values nor stored
     */
    public void testKeywordFieldUtf8LongerThan32766SourceOnly() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "keyword");
            b.field("index", false);
            b.field("doc_values", false);
            b.field("store", false);
        }));
        StringBuilder stringBuilder = new StringBuilder(32768);
        for (int i = 0; i < 32768; i++) {
            stringBuilder.append("a");
        }
        mapper.parse(source(b -> b.field("field", stringBuilder.toString())));
    }

    /**
     * In strictly columnar mode, an indexed keyword field still feeds the inverted index, so a value longer than
     * {@link IndexWriter#MAX_TERM_LENGTH} must be rejected.
     */
    public void testKeywordFieldLongerThan32766InColumnarModeIsRejected() throws Exception {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("index", true)));
        String longValue = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field", longValue)))
        );
        assertThat(e.getCause().getMessage(), containsString("UTF8 encoding is longer than the max length"));
    }

    /**
     * A non-indexed keyword in strictly columnar mode uses binary doc values, which Lucene does not limit in length,
     * so a value longer than {@link IndexWriter#MAX_TERM_LENGTH} is accepted and round-trips through synthetic source.
     */
    public void testKeywordFieldLongerThan32766NotIndexedInColumnarModeIsAccepted() throws Exception {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("index", false)));
        String longValue = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);
        assertEquals("{\"field\":\"" + longValue + "\"}", syntheticSource(mapper, b -> b.field("field", longValue)));
    }

    /**
     * Non-indexed fields have a separate, configurable ceiling that keeps values from degrading storage and scanning.
     */
    public void testKeywordFieldLongerThanNonIndexedFieldLimitInColumnarModeIsRejected() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(IndexSettings.NON_INDEXED_FIELD_MAX_VALUE_LENGTH_SETTING.getKey(), "64kb")
            .build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("index", false)))
            .documentMapper();
        String longValue = "x".repeat(64 * 1024 + 1);
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field", longValue)))
        );
        assertThat(e.getCause().getMessage(), containsString("longer than the max length 65536"));
        mapper.parse(source(b -> b.field("field", "x".repeat(64 * 1024))));
    }

    /**
     * A stored-only keyword writes neither terms nor sorted-set doc values, but the non-indexed field limit applies only in columnar
     * index modes, which do not allow {@code store}. So it keeps Lucene's term limit.
     */
    public void testStoredOnlyKeywordLongerThan32766IsRejected() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> b.field("type", "keyword").field("index", false).field("doc_values", false).field("store", true))
        );
        String longValue = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field", longValue)))
        );
        assertThat(e.getCause().getMessage(), containsString("longer than the max length " + IndexWriter.MAX_TERM_LENGTH));
    }

    /**
     * A non-indexed keyword in a standard index uses sorted-set doc values by default, so it keeps Lucene's term limit.
     */
    public void testNotIndexedSortedSetKeywordLongerThan32766IsRejected() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("index", false)));
        String longValue = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field", longValue)))
        );
        assertThat(e.getCause().getMessage(), containsString("longer than the max length " + IndexWriter.MAX_TERM_LENGTH));
    }

    /**
     * In strictly columnar mode, an array with values within {@link IndexWriter#MAX_TERM_LENGTH}
     * must round-trip with array positions preserved. A null is dropped, unless the index was created before
     * {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS}, which keeps its position.
     */
    public void testColumnarArrayOrderWithPositionsPreserved_keyword() throws IOException {
        String shortValue = randomAlphanumericOfLength(4);
        // Use a value well within the limit to verify array-order preservation without hitting the ceiling.
        String longValue = randomAlphanumericOfLength(500);
        // Whether the null keeps its place: the newest version before the change keeps it, the current one drops it.
        Map<IndexVersion, Boolean> nullKeptByVersion = Map.of(
            IndexVersion.current(),
            false,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS),
            true
        );
        for (Map.Entry<IndexVersion, Boolean> nullKept : nullKeptByVersion.entrySet()) {
            DocumentMapper mapper = columnarKeywordMapper(nullKept.getKey(), "field");
            String nullElement = nullKept.getValue() ? "null," : "";
            assertThat(
                syntheticSource(mapper, b -> b.array("field", longValue, null, shortValue)),
                containsString("\"field\":[\"" + longValue + "\"," + nullElement + "\"" + shortValue + "\"]")
            );
        }
    }

    /**
     * Test that we track the synthetic source if field is neither indexed nor has doc values nor stored
     */
    public void testSyntheticSourceForDisabledField() throws Exception {
        MapperService mapper = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "keyword").field("index", false).field("doc_values", false).field("store", false))
        );
        String value = randomAlphaOfLengthBetween(1, 20);
        assertEquals("{\"field\":\"" + value + "\"}", syntheticSource(mapper.documentMapper(), b -> b.field("field", value)));
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return false;
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        assertFalse("keyword doesn't support ignore_malformed", ignoreMalformed);
        return keywordSyntheticSourceSupport(false);
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupportColumnar(boolean ignoreMalformed) {
        assertFalse("keyword doesn't support ignore_malformed", ignoreMalformed);
        return keywordSyntheticSourceSupport(true);
    }

    private SyntheticSourceSupport keywordSyntheticSourceSupport(boolean isColumnar) {
        return new KeywordFieldSyntheticSourceSupport(
            randomBoolean() ? null : between(10, 100),
            isColumnar == false && randomBoolean(),
            usually() ? null : randomAlphaOfLength(2),
            true,
            KeywordFieldSyntheticSourceSupport.randomDocValuesParams(isColumnar == false, isColumnar),
            isColumnar
        );
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        return new IngestScriptSupport() {
            @Override
            protected StringFieldScript.Factory emptyFieldScript() {
                return (fieldName, params, searchLookup, onScriptError) -> ctx -> new StringFieldScript(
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
            protected StringFieldScript.Factory nonEmptyFieldScript() {
                return (fieldName, params, searchLookup, onScriptError) -> ctx -> new StringFieldScript(
                    fieldName,
                    params,
                    searchLookup,
                    OnScriptError.FAIL,
                    ctx
                ) {
                    @Override
                    public void execute() {
                        emit("foo");
                    }
                };
            }
        };
    }

    public void testLegacyField() throws Exception {
        // check that unknown normalizers are treated leniently on old indices
        MapperService service = createMapperService(IndexVersion.fromId(5000099), Settings.EMPTY, () -> false, mapping(b -> {
            b.startObject("mykeyw");
            b.field("type", "keyword");
            b.field("normalizer", "unknown-normalizer");
            b.endObject();
        }));
        assertThat(service.fieldType("mykeyw"), instanceOf(KeywordFieldMapper.KeywordFieldType.class));
        assertEquals(Lucene.KEYWORD_ANALYZER, ((KeywordFieldMapper.KeywordFieldType) service.fieldType("mykeyw")).normalizer());

        // check that normalizer can be updated
        merge(service, mapping(b -> {
            b.startObject("mykeyw");
            b.field("type", "keyword");
            b.field("normalizer", "lowercase");
            b.field("normalizer_skip_store_original_value", false);
            b.endObject();
        }));
        assertThat(service.fieldType("mykeyw"), instanceOf(KeywordFieldMapper.KeywordFieldType.class));
        assertNotEquals(Lucene.KEYWORD_ANALYZER, ((KeywordFieldMapper.KeywordFieldType) service.fieldType("mykeyw")).normalizer());
    }

    public void testDocValues() throws IOException {
        MapperService mapper = createMapperService(fieldMapping(b -> b.field("type", "keyword")));
        assertScriptDocValues(mapper, "foo", equalTo(List.of("foo")));
    }

    public void testDocValuesLoadedFromSource() throws IOException {
        MapperService mapper = createMapperService(fieldMapping(b -> b.field("type", "keyword").field("doc_values", false)));
        assertScriptDocValues(mapper, "foo", equalTo(List.of("foo")));
    }

    public void testDocValuesLoadedFromStoredSynthetic() throws IOException {
        MapperService mapper = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "keyword").field("doc_values", false).field("store", true))
        );
        assertScriptDocValues(mapper, "foo", equalTo(List.of("foo")));
    }

    public void testDocValuesLowCardinality() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "keyword")));
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(
            mapper.docValuesParameters(),
            equalTo(
                new FieldMapper.DocValuesParameter.Values(
                    true,
                    FieldMapper.DocValuesParameter.Values.Cardinality.LOW,
                    true,
                    true,
                    FieldMapper.DocValuesParameter.Values.OnFailure.FAIL
                )
            )
        );
        assertScriptDocValues(mapperService, List.of("bar", "foo"), equalTo(List.of("bar", "foo")));
    }

    public void testDocValuesHighCardinality() throws IOException {
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(columnarSettings, fieldMapping(b -> b.field("type", "keyword")));
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(
            mapper.docValuesParameters(),
            equalTo(
                new FieldMapper.DocValuesParameter.Values(
                    true,
                    FieldMapper.DocValuesParameter.Values.Cardinality.HIGH,
                    true,
                    true,
                    FieldMapper.DocValuesParameter.Values.OnFailure.FAIL
                )
            )
        );
        assertScriptDocValues(mapperService, List.of("bar", "foo"), equalTo(List.of("bar", "foo")));
    }

    public void testUsesMultivaluedBinaryDocValues() throws IOException {
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        KeywordFieldMapper.KeywordFieldType columnarMultivalue = (KeywordFieldMapper.KeywordFieldType) createMapperService(
            columnarSettings,
            fieldMapping(b -> b.field("type", "keyword"))
        ).fieldType("field");
        assertTrue(columnarMultivalue.usesMultivaluedBinaryDocValues());

        KeywordFieldMapper.KeywordFieldType columnarSingleValue = (KeywordFieldMapper.KeywordFieldType) createMapperService(
            columnarSettings,
            fieldMapping(b -> b.field("type", "keyword").field("multi_value", false))
        ).fieldType("field");
        assertFalse(columnarSingleValue.usesMultivaluedBinaryDocValues());

        KeywordFieldMapper.KeywordFieldType standardMultivalue = (KeywordFieldMapper.KeywordFieldType) createMapperService(
            fieldMapping(b -> b.field("type", "keyword"))
        ).fieldType("field");
        assertFalse(standardMultivalue.usesMultivaluedBinaryDocValues());
    }

    /**
     * Keyword high-cardinality doc values have used the SeparateCount format since 9.4.0. This test pins that contract for the
     * current index version.
     */
    public void testHighCardinalityDocValuesUsesSeparateCountFormat() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "keyword")));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", randomAlphanumericOfLength(10))));

        var fieldType = (KeywordFieldMapper.KeywordFieldType) mapper.mappers().getFieldType("field");
        assertEquals(BinaryDocValuesFormat.COLUMNAR_PAYLOAD, fieldType.binaryFormat());
        assertTrue(doc.rootDoc().getFields("field.counts").isEmpty());
    }

    /**
     * Keyword high-cardinality doc values are written via a MultiValuedBinaryDocValuesField. As of 9.4.0 they use the SeparateCount. The
     * primary write path must produce SeparateCount output regardless of indexCreatedVersion so the read path
     * (AbstractBinaryDocValuesQuery / BytesRefsFromBinaryMultiSeparateCountBlockLoader) can decode it.
     */
    public void testHighCardinalityDocValuesUsesSeparateCountFormatForPreviousIndexVersion() throws IOException {
        IndexVersion legacyVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES);
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(legacyVersion, columnarSettings, fieldMapping(b -> b.field("type", "keyword")))
            .documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", randomAlphanumericOfLength(10))));

        assertFalse(
            "primary keyword high-cardinality doc_values must be written in SeparateCount format (with .counts companion) even for "
                + "legacy index versions",
            doc.rootDoc().getFields("field.counts").isEmpty()
        );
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

    /**
     * Both values go to the main column because {@code ignore_above} is a no-op in strictly columnar mode.
     * The second value is still rejected by {@code multi_value=false} enforcement.
     */
    public void testMultiValueFalseRejectsNormalPlusIgnoreAboveFallback() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5).field("multi_value", false))
        );
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", randomAlphanumericOfLength(3), randomAlphanumericOfLength(20))))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * Both values go to the main column because {@code ignore_above} is a no-op in strictly columnar mode.
     * The second value is still rejected by {@code multi_value=false} enforcement.
     */
    public void testMultiValueFalseRejectsIgnoreAboveFallbackPlusNormal() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5).field("multi_value", false))
        );
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", randomAlphanumericOfLength(20), randomAlphanumericOfLength(3))))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * Both values exceed {@code ignore_above}, but the limit is a no-op in strictly columnar mode,
     * so both go to the main column and the second is rejected by {@code multi_value=false}.
     */
    public void testMultiValueFalseRejectsTwoIgnoreAboveFallbacks() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5).field("multi_value", false))
        );
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", randomAlphanumericOfLength(20), randomAlphanumericOfLength(20))))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * Pre-gate BWC: first value is indexed normally; second exceeds {@code ignore_above} and routes
     * to {@code field._original}. The second write is still rejected by {@code multi_value=false}.
     */
    public void testMultiValueFalseRejectsNormalPlusIgnoreAboveFallback_preGate() throws IOException {
        IndexVersion preGate = IndexVersionUtils.getPreviousVersion(IndexVersions.IGNORE_ABOVE_NO_OP_IN_COLUMNAR);
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            preGate,
            fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5).field("multi_value", false))
        );
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", randomAlphanumericOfLength(3), randomAlphanumericOfLength(20))))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * Pre-gate BWC: first value exceeds {@code ignore_above} and routes to {@code field._original};
     * second value indexes normally. The second write is still rejected by {@code multi_value=false}.
     */
    public void testMultiValueFalseRejectsIgnoreAboveFallbackPlusNormal_preGate() throws IOException {
        IndexVersion preGate = IndexVersionUtils.getPreviousVersion(IndexVersions.IGNORE_ABOVE_NO_OP_IN_COLUMNAR);
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            preGate,
            fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5).field("multi_value", false))
        );
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", randomAlphanumericOfLength(20), randomAlphanumericOfLength(3))))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * Pre-gate BWC: both values exceed {@code ignore_above} and would both route to {@code field._original}.
     * Enforcement throws on the second write.
     */
    public void testMultiValueFalseRejectsTwoIgnoreAboveFallbacks_preGate() throws IOException {
        IndexVersion preGate = IndexVersionUtils.getPreviousVersion(IndexVersions.IGNORE_ABOVE_NO_OP_IN_COLUMNAR);
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            preGate,
            fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5).field("multi_value", false))
        );
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", randomAlphanumericOfLength(20), randomAlphanumericOfLength(20))))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    public void testMultiValueFalseAcceptsSingleIgnoreAboveValue() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5).field("multi_value", false))
        );
        String value = randomAlphanumericOfLength(20);
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", value)));
        // multi_value: false fields always store raw bytes (no payload framing), whether columnar or not.
        var expectedBytesValue = new BytesRef(value);
        assertThat(doc.rootDoc().getFields("field").stream().anyMatch(f -> expectedBytesValue.equals(f.binaryValue())), equalTo(true));
        assertThat(doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())), equalTo(false));
    }

    public void testMultiValueFalseAcceptsSingleNull() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("multi_value", false)));
        mapper.parse(source(b -> b.nullField("field")));
    }

    /**
     * A sub-field configures {@code multi_value=false}. Parent field has two values, each of which triggers a sub-field parse so
     * enforcement on the sub-field fires twice and throws, rejecting the second value.
     */
    public void testMultiValueFalseOnMultiFieldRejectsParentSecondValue() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(mapping(b -> {
            b.startObject("parent").field("type", "keyword");
            b.startObject("fields");
            b.startObject("child").field("type", "keyword").field("multi_value", false).endObject();
            b.endObject();
            b.endObject();
        }));
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("parent", randomAlphanumericOfLength(3), randomAlphanumericOfLength(4))))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    public void testMultiValueFalseOnMultiFieldAcceptsParentSingleValue() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(mapping(b -> {
            b.startObject("parent").field("type", "keyword");
            b.startObject("fields");
            b.startObject("child").field("type", "keyword").field("multi_value", false).endObject();
            b.endObject();
            b.endObject();
        }));
        mapper.parse(source(b -> b.field("parent", randomAlphanumericOfLength(5))));
    }

    /**
     * Parent has {@code multi_value=false}. Enforcement on the parent's slot fires before multi-fields are processed, so the second value
     * throws on the parent's path.
     */
    public void testMultiValueFalseOnParentWithMultiFieldRejectsParentArray() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(mapping(b -> {
            b.startObject("parent").field("type", "keyword").field("multi_value", false);
            b.startObject("fields");
            b.startObject("child").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("parent", randomAlphanumericOfLength(3), randomAlphanumericOfLength(4))))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * Verifies that {@link org.elasticsearch.index.mapper.blockloader.docvalues.fn.ByteLengthFromBytesRefDocValuesBlockLoader}
     * correctly reads byte lengths from a high-cardinality keyword field (columnar mode) mapped with
     * {@code doc_values.multi_value: false}. With {@code multi_value: false} the doc-values are written as plain
     * {@code BinaryDocValues} (no {@code .counts} companion field), so the loader takes the {@code SingleValued} code path. Three
     * documents are indexed — two with values and one sparse — and the loader must return the correct byte lengths including {@code null}
     * for the sparse document.
     */
    public void testMultiValueFalseHighCardinalityByteLengthBlockLoader() throws IOException {
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(
            columnarSettings,
            fieldMapping(b -> b.field("type", "keyword").field("multi_value", false))
        );
        DocumentMapper mapper = mapperService.documentMapper();

        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(mapper.parse(source(b -> b.field("field", "foo"))).rootDoc());
            iw.addDocument(mapper.parse(source(b -> {})).rootDoc());
            iw.addDocument(mapper.parse(source(b -> b.field("field", "elasticsearch"))).rootDoc());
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

                    @Override
                    public BlockLoaderFunctionConfig blockLoaderFunctionConfig() {
                        return new BlockLoaderFunctionConfig.JustFunction(BlockLoaderFunctionConfig.Function.BYTE_LENGTH);
                    }
                });
            var columnReaderSource = blockLoader.columnAtATimeReader(ctx);
            assertNotNull("ByteLengthFromBytesRefDocValuesBlockLoader must support column-at-a-time reading", columnReaderSource);
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            try (BlockLoader.ColumnAtATimeReader columnReader = columnReaderSource.apply(breaker)) {
                TestBlock block = (TestBlock) columnReader.read(TestBlock.factory(), TestBlock.docs(0, 1, 2), 0, false);
                assertThat(block.size(), equalTo(3));
                assertThat(block.get(0), equalTo("foo".length()));
                assertThat(block.get(1), nullValue());
                assertThat(block.get(2), equalTo("elasticsearch".length()));
            }
        });
    }

    public void testFieldTypeWithSkipDocValues_LogsDbModeDisabledSetting() throws IOException {
        final MapperService mapperService = createMapperService(
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name())
                .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
                .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), false)
                .build(),
            mapping(b -> {
                b.startObject("host.name");
                b.field("type", "keyword");
                b.endObject();
            })
        );

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertTrue(mapper.fieldType().indexType().hasTerms());
    }

    public void testFieldTypeWithSkipDocValues_LogsDbMode() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertTrue(mapper.fieldType().indexType().hasDocValuesSkipper());
        assertFalse(mapper.fieldType().indexType().hasTerms());
    }

    public void testFieldTypeDefault_StandardMode() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.STANDARD.name())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertTrue(mapper.fieldType().hasDocValues());
        assertTrue(mapper.fieldType().indexType().hasTerms());
        assertFalse(mapper.fieldType().indexType().hasDocValuesSkipper());
    }

    public void testFieldTypeDefault_NonMatchingFieldName() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "hostname")
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("hostname");
            b.field("type", "keyword");
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("hostname");
        assertTrue(mapper.fieldType().hasDocValues());
        assertTrue(mapper.fieldType().indexType().hasTerms());
        assertFalse(mapper.fieldType().indexType.hasDocValuesSkipper());
    }

    public void testFieldTypeDefault_ConfiguredIndexedWithSettingOverride() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.field("index", true);
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertTrue(mapper.fieldType().hasDocValues());
        assertTrue(mapper.fieldType().indexType().hasDocValuesSkipper());
        assertFalse(mapper.fieldType().indexType().hasTerms());
    }

    public void testFieldTypeDefault_ConfiguredIndexedWithoutSettingOverride() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.field("index", true);
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertTrue(mapper.fieldType().hasDocValues());
        assertFalse(mapper.fieldType().indexType().hasDocValuesSkipper());
        assertTrue(mapper.fieldType().indexType().hasTerms());
    }

    public void testFieldTypeDefault_ConfiguredDocValues() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.field("doc_values", true);
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertTrue(mapper.fieldType().hasDocValues());
        assertFalse(mapper.fieldType().indexType().hasDocValuesSkipper());
        assertTrue(mapper.fieldType().indexType().hasTerms());
    }

    public void testFieldTypeDefault_LogsDbMode_NonSortField() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name())
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertTrue(mapper.fieldType().hasDocValues());
        assertTrue(mapper.fieldType().indexType().hasTerms());
        assertFalse(mapper.fieldType().indexType().hasDocValuesSkipper());
    }

    public void testFieldTypeWithSkipDocValues_IndexedFalseDocValuesTrue() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.field("index", false);
            b.field("doc_values", true);
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertTrue(mapper.fieldType().hasDocValues());
        assertTrue(mapper.fieldType().indexType().hasDocValuesSkipper());
        assertFalse(mapper.fieldType().indexType().hasTerms());
    }

    public void testFieldTypeDefault_IndexedFalseDocValuesFalse() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.field("index", false);
            b.field("doc_values", false);
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertFalse(mapper.fieldType().hasDocValues());
        assertThat(mapper.fieldType().indexType(), equalTo(IndexType.NONE));
        assertFalse(mapper.fieldType().indexType().hasDocValuesSkipper());
    }

    public void testFieldTypeWithSkipDocValues_ColumnarLogsDbModeDisabledSetting() throws IOException {
        final MapperService mapperService = createMapperService(
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB_COLUMNAR.getName())
                .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
                .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), false)
                .build(),
            mapping(b -> {
                b.startObject("host.name");
                b.field("type", "keyword");
                b.endObject();
            })
        );

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertFalse(mapper.fieldType().indexType().hasTerms());
        assertFalse(mapper.fieldType().indexType().hasDocValuesSkipper());
    }

    public void testFieldTypeWithSkipDocValues_ColumnarLogsDbMode() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB_COLUMNAR.getName())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        // Index sort fields in LOGSDB_COLUMNAR stay at cardinality:high (binary doc values); no doc values skipper.
        assertFalse(mapper.fieldType().indexType().hasDocValuesSkipper());
        assertFalse(mapper.fieldType().indexType().hasTerms());
    }

    public void testFieldTypeDefault_ColumnarLogsDbMode_NonSortField() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB_COLUMNAR.getName())
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), true)
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.endObject();
        }));

        final KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("host.name");
        assertTrue(mapper.fieldType().hasDocValues());
        assertFalse(mapper.fieldType().indexType().hasTerms());
        assertFalse(mapper.fieldType().indexType().hasDocValuesSkipper());
    }

    public void testValueIsStoredWhenItExceedsIgnoreAboveAndFieldIsNotAMultiField() throws IOException {
        // given
        MapperService mapperService = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("potato");
            b.field("type", "keyword");
            b.field("ignore_above", 1);
            b.endObject();
        }));

        // when
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("potato");
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> { b.field("potato", "this value is too long"); }));

        // then

        // for synthetic source, we expect to store a copy of this value in Lucene otherwise _source cannot be reconstructed
        assertThat(doc.rootDoc().getField(mapper.fieldType().syntheticSourceFallbackFieldName()), Matchers.notNullValue());
    }

    /**
     * Verifies that a lack of values that don't exceed ignore_above doesn't break anything.
     */
    public void testSyntheticSourceWhenAllValuesExceedIgnoreAbove() throws IOException {
        MapperService mapperService = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("field");
            b.field("type", "keyword");
            b.field("ignore_above", 5);
            b.endObject();
        }));

        String longValue1 = "this value is long";
        String longValue2 = "this value is long too";

        // long values should be present in synthetic source regardless
        assertEquals(
            "{\"field\":[\"" + longValue1 + "\",\"" + longValue2 + "\"]}",
            syntheticSource(mapperService.documentMapper(), b -> b.array("field", longValue1, longValue2))
        );
    }

    public void testValueIsNotStoredWhenItExceedsIgnoreAboveAndFieldIsAMultiField() throws IOException {
        // given
        MapperService mapperService = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("potato").field("type", "text");
            {
                b.startObject("fields");
                {
                    b.startObject("tomato").field("type", "keyword");
                    b.field("ignore_above", 1);
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));

        // when
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("potato.tomato");
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> { b.field("potato", "this value is too long"); }));

        // then

        // despite exceeding ignore_above, because the field is a multi field, we don't need to store anything extra in Lucene as _source
        // can be reconstructed via the parent
        assertThat(doc.rootDoc().getField(mapper.fieldType().syntheticSourceFallbackFieldName()), Matchers.nullValue());
    }

    public void testValueExceedsIgnoreAboveWhenSyntheticSourceDisabled() throws IOException {
        // given
        final MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("potato");
            b.field("type", "keyword");
            b.field("ignore_above", 1);
            b.endObject();
        }));

        // when
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("potato");
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> { b.field("potato", "this value is too long"); }));

        // then

        // despite exceeding ignore_above, because synthetic source is disabled, we don't expect to store anything
        assertThat(doc.rootDoc().getField(mapper.fieldType() + "_original"), Matchers.nullValue());
    }

    public void testIgnoredFieldStoredInBinaryDocValuesForLogsDbIndex() throws IOException {
        // given
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name()).build();
        DocumentMapper mapper = createMapperService(
            IndexVersions.STORE_IGNORED_WILDCARD_FIELDS_IN_BINARY_DOC_VALUES,
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5))
        ).documentMapper();

        // when
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "valuetoolong").field("@timestamp", Instant.now())));

        // then
        assertFalse(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof org.apache.lucene.document.StoredField));
        assertTrue(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof MultiValuedBinaryDocValuesField));
    }

    public void testIgnoredFieldStoredInStoredFieldsForStandardIndex() throws IOException {
        // given
        DocumentMapper mapper = createSytheticSourceMapperService(fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5)))
            .documentMapper();

        // when
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "valuetoolong")));

        // then

        // except stored fields to be used for ignored fields - this happens because TSDB doc values format is not enabled
        assertTrue(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof org.apache.lucene.document.StoredField));
        assertFalse(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof MultiValuedBinaryDocValuesField));
    }

    /**
     * Indices between STORE_IGNORED_KEYWORDS_IN_BINARY_DOC_VALUES and STORE_IGNORED_WILDCARD_FIELDS_IN_BINARY_DOC_VALUES stored ignored
     * keyword fields in binary doc values regardless of doc values format, so we must continue reading them that way
     */
    public void testIgnoredFieldStoredInBinaryDocValuesForPreviousIndexVersion() throws IOException {
        // given
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.STANDARD.name())
            .put("index.mapping.source.mode", "synthetic")
            .build();
        DocumentMapper mapper = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.STORE_IGNORED_WILDCARD_FIELDS_IN_BINARY_DOC_VALUES),
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5))
        ).documentMapper();

        // when
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "valuetoolong")));

        // then
        assertFalse(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof org.apache.lucene.document.StoredField));
        assertTrue(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof MultiValuedBinaryDocValuesField));
    }

    /**
     * Pre-gate BWC: on a columnar index created before {@link IndexVersions#IGNORE_ABOVE_NO_OP_IN_COLUMNAR},
     * a value exceeding {@code ignore_above} must populate {@code _ignored} and write a fallback to
     * {@code field._original} (binary doc values, matching the logsdb storage format).
     */
    public void testIgnoredFieldStoredInBinaryDocValuesForPreGateColumnarIndex() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.IGNORE_ABOVE_NO_OP_IN_COLUMNAR),
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("ignore_above", 5))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "valuetoolong")));

        assertTrue(
            "_ignored must contain 'field'",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue()))
        );
        assertFalse(
            "field._original must not use stored fields in columnar mode",
            doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof org.apache.lucene.document.StoredField)
        );
        assertTrue(
            "field._original must be written as binary doc values",
            doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof MultiValuedBinaryDocValuesField)
        );
    }

    @Override
    protected String randomSyntheticSourceKeep() {
        // Only option all keeps array source in ignored source.
        return randomFrom("all");
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        return List.of(new SortShortcutSupport(this::minimalMapping, this::writeField, true));
    }

    /**
     * Parsing a keyword field that contains a SMILE binary value (VALUE_EMBEDDED_OBJECT token)
     * must not throw a NullPointerException. Binary values have no text representation and should
     * be treated as null by the parser, so the field must be skipped rather than indexed.
     *
     * Regression test for when {@code KeywordFieldMapper.parseCreateField}
     * calls {@code optimizedTextOrNull()}, which for binary SMILE tokens returned {@code new Text(null)}
     * instead of {@code null}.
     */
    public void testParseSmileBinaryValueInKeywordField() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        ByteArrayOutputStream os = new ByteArrayOutputStream();
        try (XContentGenerator generator = XContentType.SMILE.xContent().createGenerator(os)) {
            generator.writeStartObject();
            generator.writeBinaryField("field", new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 });
            generator.writeEndObject();
        }

        SourceToParse source = new SourceToParse("1", new BytesArray(os.toByteArray()), XContentType.SMILE);

        // Binary values have no text representation; the keyword field must be skipped without NPE.
        ParsedDocument doc = mapper.parse(source);
        assertThat(doc.rootDoc().getFields("field"), empty());
    }

    public void testHighCardinalityAllowedForIndexSortField() throws IOException {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB_COLUMNAR.name())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host.name")
            .build();
        // BinarySortField makes high-cardinality binary doc values index-sortable, so this must succeed.
        MapperService ms = createMapperService(settings, mapping(b -> {
            b.startObject("host.name");
            b.field("type", "keyword");
            b.endObject();
        }));
        assertNotNull(ms.fieldType("host.name"));
    }

    public void testColumnarKeywordArrayOrderRoundTrip() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.name()).build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> b.startObject("field").field("type", "keyword").endObject()))
            .documentMapper();

        String v1 = randomAlphanumericOfLength(4);
        String v2 = randomAlphanumericOfLength(4);
        String v3 = randomAlphanumericOfLength(4);
        // Duplicate v2 — sorted-deduped doc-values order would collapse it; arrival order must be preserved.
        assertThat(
            syntheticSource(mapper, b -> b.array("field", v2, v1, v3, v2)),
            containsString("\"field\":[\"" + v2 + "\",\"" + v1 + "\",\"" + v3 + "\",\"" + v2 + "\"]")
        );
    }

    public void testStoreNotAllowedInColumnarMode() throws IOException {
        for (IndexMode indexMode : new IndexMode[] { IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR }) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperParsingException e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("store", true)))
            );
            assertThat(
                e.getMessage(),
                containsString("[store] cannot be enabled on field [field] in [" + indexMode.getName() + "] index mode")
            );
        }
    }

    /**
     * An array of objects mixing a scalar value with an inner array must preserve both. This means that we must record offsets for every
     * value regardless of whether they're in an immediate array or not.
     */
    public void testColumnarKeywordArrayOfObjectsWithMixedScalarAndInnerArrayValues() throws IOException {
        DocumentMapper mapper = columnarKeywordMapper("obj.field");

        String result = syntheticSource(mapper, b -> {
            b.startArray("obj");
            b.startObject().field("field", "a").endObject();
            b.startObject().startArray("field").value("b").value("c").endArray().endObject();
            b.endArray();
        });
        assertThat(result, containsString("\"obj.field\":[\"a\",\"b\",\"c\"]"));
    }

    /**
     * A scalar value at the root must round-trip as a scalar; it should not be reshaped into a single-element array.
     */
    public void testColumnarKeywordSingleScalarStaysScalar() throws IOException {
        DocumentMapper mapper = columnarKeywordMapper("field");

        String value = randomAlphanumericOfLength(4);
        String result = syntheticSource(mapper, b -> b.field("field", value));
        assertThat(result, containsString("\"field\":\"" + value + "\""));
        assertThat(result, Matchers.not(containsString("\"field\":[")));
    }

    /**
     * This tests the single-valued optimization path.
     */
    public void testColumnarKeywordSingleElementArrayIsReshapedToScalar() throws IOException {
        DocumentMapper mapper = columnarKeywordMapper("field");

        String value = randomAlphanumericOfLength(4);
        String result = syntheticSource(mapper, b -> b.array("field", value));
        assertThat(result, containsString("\"field\":\"" + value + "\""));
        assertThat(result, Matchers.not(containsString("\"field\":[")));
    }

    /**
     * Insertion order in a multi-value array must be preserved. Without the offsets table the sorted-set fallback would reorder this
     * to {@code [a, b, c]}; the offsets entry survives the new write gate because it carries more than one slot.
     */
    public void testColumnarKeywordReverseSortedArrayPreservesOrder() throws IOException {
        DocumentMapper mapper = columnarKeywordMapper("field");

        String result = syntheticSource(mapper, b -> b.array("field", "c", "b", "a"));
        assertThat(result, containsString("\"field\":[\"c\",\"b\",\"a\"]"));
    }

    /**
     * A single-element null array is dropped, so the field is absent.
     */
    public void testColumnarSingleElementArrayNullIsAbsent() throws IOException {
        DocumentMapper mapper = columnarKeywordMapper("field");

        String result = syntheticSource(mapper, b -> {
            b.startArray("field");
            b.nullValue();
            b.endArray();
        });
        assertEquals("{}", result);
    }

    /**
     * An index created before {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS} must round-trip a single-element null
     * array as {@code [null]}. This test is a complement to {@link #testColumnarKeywordSingleElementArrayIsReshapedToScalar}. The doc
     * values are empty for nulls, meaning we have nothing to reconstruct the source from. This is why offsets are important - they tell
     * us that a null element was present.
     */
    public void testLegacyColumnarSingleElementArrayNullRoundTrip() throws IOException {
        DocumentMapper mapper = columnarKeywordMapper(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS),
            "field"
        );

        String result = syntheticSource(mapper, b -> {
            b.startArray("field");
            b.nullValue();
            b.endArray();
        });
        assertThat(result, containsString("\"field\":[null]"));
    }

    private DocumentMapper columnarKeywordMapper(String fieldName) throws IOException {
        return columnarKeywordMapper(IndexVersion.current(), fieldName);
    }

    private DocumentMapper columnarKeywordMapper(IndexVersion version, String fieldName) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        return createMapperService(version, settings, mapping(b -> b.startObject(fieldName).field("type", "keyword").endObject()))
            .documentMapper();
    }

    /**
     * A field that promises a value for every document gets none from an empty string the index reads as a null, so
     * the document is rejected exactly as one holding an explicit null is.
     */
    public void testEmptyStringDoesNotSatisfyNullabilityFalse() throws IOException {
        final DocumentMapper mapper = emptyStringAsNullColumnar(b -> {
            b.field("type", "keyword");
            b.field("nullability", false);
        }).documentMapper();

        final DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field", "")))
        );
        assertThat(e.getMessage(), containsString("configured with [nullability=false] but no value was provided"));

        // A value the index keeps satisfies it, and so does an empty string where the setting is off.
        assertNotNull(mapper.parse(source(b -> b.field("field", "a"))));
    }

    /** With {@code on_failure: ignore} the document is kept and the field ignored, as it is for an explicit null. */
    public void testEmptyStringUnderNullabilityFalseCanBeIgnored() throws IOException {
        final DocumentMapper mapper = emptyStringAsNullColumnar(b -> {
            b.field("type", "keyword");
            b.field("nullability", false).field("on_failure", "ignore");
        }).documentMapper();

        final ParsedDocument doc = mapper.parse(source(b -> b.field("field", "")));
        assertThat(fieldsOf(doc), not(hasItem(containsString("field"))));
    }

    private MapperService emptyStringAsNullColumnar(CheckedConsumer<XContentBuilder, IOException> field) throws IOException {
        return createMapperService(
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                .put(FieldMapper.EMPTY_KEYWORD_STRING_AS_NULL_SETTING.getKey(), true)
                .build(),
            fieldMapping(field)
        );
    }

    private MapperService emptyStringAsNull(CheckedConsumer<XContentBuilder, IOException> field) throws IOException {
        return createMapperService(
            Settings.builder().put(FieldMapper.EMPTY_KEYWORD_STRING_AS_NULL_SETTING.getKey(), true).build(),
            fieldMapping(field)
        );
    }

    /** The fields a document holds for {@code field}, as text, so two documents can be compared by what they index. */
    private static List<String> fieldsOf(ParsedDocument doc) {
        return doc.rootDoc()
            .getFields("field")
            .stream()
            .map(f -> f.fieldType().docValuesType() + ":" + (f.binaryValue() != null ? f.binaryValue().utf8ToString() : f.stringValue()))
            .toList();
    }

    public void testEmptyStringAsNullReadsAsNull() throws IOException {
        final DocumentMapper mapper = emptyStringAsNull(b -> b.field("type", "keyword")).documentMapper();
        final ParsedDocument empty = mapper.parse(source(b -> b.field("field", "")));
        assertEquals(fieldsOf(mapper.parse(source(b -> b.nullField("field")))), fieldsOf(empty));
        assertTrue(empty.rootDoc().getFields("field").isEmpty());
    }

    public void testEmptyStringIsAValueWhenTheSettingIsOff() throws IOException {
        final DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "keyword")));
        final ParsedDocument doc = mapper.parse(source(b -> b.field("field", "")));
        assertFalse(fieldsOf(doc).isEmpty());
        assertNotEquals(fieldsOf(mapper.parse(source(b -> b.nullField("field")))), fieldsOf(doc));
    }

    public void testEmptyStringAsNullTakesTheNullValue() throws IOException {
        final DocumentMapper mapper = emptyStringAsNull(b -> b.field("type", "keyword").field("null_value", "NA")).documentMapper();
        assertEquals(fieldsOf(mapper.parse(source(b -> b.nullField("field")))), fieldsOf(mapper.parse(source(b -> b.field("field", "")))));
        assertThat(
            mapper.parse(source(b -> b.field("field", ""))).rootDoc().getFields("field").get(0).binaryValue().utf8ToString(),
            equalTo("NA")
        );
    }

    public void testEmptyStringAsNullWithinAnArray() throws IOException {
        final DocumentMapper mapper = emptyStringAsNull(b -> b.field("type", "keyword")).documentMapper();
        assertEquals(
            fieldsOf(mapper.parse(source(b -> b.array("field", "a", null, "b")))),
            fieldsOf(mapper.parse(source(b -> b.array("field", "a", "", "b"))))
        );
    }

    public void testEmptyStringAsNullIsNotInSyntheticSource() throws IOException {
        final MapperService mapperService = createMapperService(
            Settings.builder()
                .put(FieldMapper.EMPTY_KEYWORD_STRING_AS_NULL_SETTING.getKey(), true)
                .put("index.mapping.source.mode", "synthetic")
                .build(),
            fieldMapping(b -> b.field("type", "keyword"))
        );
        assertEquals("{}", syntheticSource(mapperService.documentMapper(), b -> b.field("field", "")));
    }

    public void testSearchingForAnEmptyStringAsksForTheDocumentsWithNoValue() throws IOException {
        final MapperService mapperService = emptyStringAsNull(b -> b.field("type", "keyword"));
        final SearchExecutionContext context = createSearchExecutionContext(mapperService);
        final MappedFieldType fieldType = mapperService.fieldType("field");
        final Query expected = new BooleanQuery.Builder().add(Queries.ALL_DOCS_INSTANCE, BooleanClause.Occur.FILTER)
            .add(fieldType.existsQuery(context), BooleanClause.Occur.MUST_NOT)
            .build();
        assertEquals(expected, fieldType.termQuery("", context));
        assertEquals(expected, fieldType.termsQuery(List.of(""), context));
    }

    public void testSearchingForAnEmptyStringIsATermQueryWhenTheSettingIsOff() throws IOException {
        final MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "keyword")));
        final SearchExecutionContext context = createSearchExecutionContext(mapperService);
        assertEquals(new TermQuery(new Term("field", "")), mapperService.fieldType("field").termQuery("", context));
    }

    public void testSearchingForAnEmptyStringFindsTheNullValueWhenOneIsConfigured() throws IOException {
        final MapperService mapperService = emptyStringAsNull(b -> b.field("type", "keyword").field("null_value", ""));
        final SearchExecutionContext context = createSearchExecutionContext(mapperService);
        assertEquals(new TermQuery(new Term("field", "")), mapperService.fieldType("field").termQuery("", context));
    }

    public void testEmptyStringAsNullCannotBeUpdated() throws IOException {
        final MapperService mapperService = emptyStringAsNull(b -> b.field("type", "keyword"));
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> mapperService.getIndexSettings()
                .getScopedSettings()
                .updateSettings(
                    Settings.builder().put(FieldMapper.EMPTY_KEYWORD_STRING_AS_NULL_SETTING.getKey(), false).build(),
                    Settings.builder(),
                    Settings.builder(),
                    "index"
                )
        );
        assertThat(e.getMessage(), containsString("final"));
    }

    public void testScriptedFieldIsNotStaticallySingleValued() throws IOException {
        assertScriptedFieldIsNotStaticallySingleValued("non-empty");
    }

    public void testBloomFilterParameterIsReadAndSerialized() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final Settings columnar = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        for (Boolean value : new Boolean[] { null, true, false }) {
            final MapperService mapperService = createMapperService(columnar, fieldMapping(b -> {
                b.field("type", "keyword");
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
                    () -> createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("bloom_filter", value)))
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
            () -> createMapperService(older, columnar, fieldMapping(b -> b.field("type", "keyword").field("bloom_filter", true)))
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
            () -> createMapperService(sorted, fieldMapping(b -> b.field("type", "keyword").field("bloom_filter", false)))
        );
        assertThat(e.getMessage(), containsString("Parameter [bloom_filter] is not supported on [field], the primary index sort field"));
        // Without the parameter the same field maps.
        createMapperService(sorted, fieldMapping(b -> b.field("type", "keyword")));
    }

    public void testBloomFilterParameterMustBeABoolean() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final Settings columnar = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        expectThrows(
            MapperParsingException.class,
            () -> createMapperService(columnar, fieldMapping(b -> b.field("type", "keyword").field("bloom_filter", "maybe")))
        );
    }

    public void testBloomFilterParameterCannotBeUpdated() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final Settings columnar = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        final MapperService mapperService = createMapperService(
            columnar,
            fieldMapping(b -> b.field("type", "keyword").field("bloom_filter", true))
        );
        // Restating the value is fine.
        merge(mapperService, fieldMapping(b -> b.field("type", "keyword").field("bloom_filter", true)));
        final Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, fieldMapping(b -> b.field("type", "keyword").field("bloom_filter", false)))
        );
        assertThat(e.getMessage(), containsString("Cannot update parameter [bloom_filter] from [true] to [false]"));
    }
}
