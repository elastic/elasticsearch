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
import org.apache.lucene.analysis.StopFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.analysis.core.WhitespaceAnalyzer;
import org.apache.lucene.analysis.en.EnglishAnalyzer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.document.column.BinaryColumn;
import org.apache.lucene.document.column.Column;
import org.apache.lucene.document.column.ColumnBatch;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.queries.spans.FieldMaskingSpanQuery;
import org.apache.lucene.queries.spans.SpanNearQuery;
import org.apache.lucene.queries.spans.SpanOrQuery;
import org.apache.lucene.queries.spans.SpanTermQuery;
import org.apache.lucene.queryparser.classic.ParseException;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MultiPhraseQuery;
import org.apache.lucene.search.PhraseQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.SynonymQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.CannedTokenStream;
import org.apache.lucene.tests.analysis.MockSynonymAnalyzer;
import org.apache.lucene.tests.analysis.Token;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.search.MultiPhrasePrefixQuery;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.CharFilterFactory;
import org.elasticsearch.index.analysis.CustomAnalyzer;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.analysis.LowercaseNormalizer;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.analysis.StandardTokenizerFactory;
import org.elasticsearch.index.analysis.TokenFilterFactory;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.LeafFieldData;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.TextFieldMapper.TextFieldType;
import org.elasticsearch.index.query.IntervalQueryBuilder;
import org.elasticsearch.index.query.IntervalsSourceProvider;
import org.elasticsearch.index.query.MatchPhrasePrefixQueryBuilder;
import org.elasticsearch.index.query.MatchPhraseQueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.search.MatchQueryParser;
import org.elasticsearch.index.search.QueryStringQueryParser;
import org.elasticsearch.script.field.TextDocValuesField;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.junit.AssumptionViolatedException;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.core.Is.is;

public class TextFieldMapperTests extends MapperTestCase {

    @Override
    protected Object getSampleValueForDocument() {
        return "value";
    }

    public final void testExistsQueryIndexDisabled() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("index", false);
            b.field("norms", false);
        }));
        assertExistsQuery(mapperService);
        assertParseMinimalWarnings();
    }

    public final void testExistsQueryIndexDisabledStoreTrue() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("index", false);
            b.field("norms", false);
            b.field("store", true);
        }));
        assertExistsQuery(mapperService);
        assertParseMinimalWarnings();
    }

    public final void testExistsQueryWithNorms() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            minimalMapping(b);
            b.field("norms", false);
        }));
        assertExistsQuery(mapperService);
        assertParseMinimalWarnings();
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerUpdateCheck("fielddata", b -> b.field("fielddata", true), m -> {
            TextFieldType ft = (TextFieldType) m.fieldType();
            assertTrue(ft.fielddata());
        });
        checker.registerUpdateCheck("fielddata_frequency_filter", b -> {
            b.field("fielddata", true);
            b.startObject("fielddata_frequency_filter");
            {
                b.field("min", 10);
                b.field("max", 20);
                b.field("min_segment_size", 100);
            }
            b.endObject();
        }, m -> {
            TextFieldType ft = (TextFieldType) m.fieldType();
            assertEquals(10, ft.fielddataMinFrequency(), 0);
            assertEquals(20, ft.fielddataMaxFrequency(), 0);
            assertEquals(100, ft.fielddataMinSegmentSize());
        });
        checker.registerUpdateCheck(
            "eager_global_ordinals",
            b -> b.field("eager_global_ordinals", "true"),
            m -> assertTrue(m.fieldType().eagerGlobalOrdinals())
        );
        checker.registerUpdateCheck("search_analyzer", b -> {
            b.field("analyzer", "default");
            b.field("search_analyzer", "keyword");
        }, m -> assertEquals("keyword", m.fieldType().getTextSearchInfo().searchAnalyzer().name()));
        checker.registerUpdateCheck("search_quote_analyzer", b -> {
            b.field("analyzer", "default");
            b.field("search_analyzer", "keyword");
            b.field("search_quote_analyzer", "standard");
        }, m -> assertEquals("standard", m.fieldType().getTextSearchInfo().searchQuoteAnalyzer().name()));

        checker.registerConflictCheck("index", b -> b.field("index", false));
        checker.registerConflictCheck("store", b -> b.field("store", true));
        checker.registerConflictCheck("doc_values", b -> b.field("doc_values", true));
        checker.registerIgnoredParameter("multi_value");
        checker.registerIgnoredParameter("nullability");
        checker.registerIgnoredParameter("on_failure");
        checker.registerConflictCheck("index_phrases", b -> b.field("index_phrases", true));
        checker.registerConflictCheck("index_prefixes", b -> b.startObject("index_prefixes").endObject());
        checker.registerConflictCheck("index_options", b -> b.field("index_options", "docs"));
        checker.registerConflictCheck("similarity", b -> b.field("similarity", "boolean"));
        checker.registerConflictCheck("analyzer", b -> b.field("analyzer", "keyword"));
        checker.registerConflictCheck("term_vector", b -> b.field("term_vector", "yes"));

        checker.registerConflictCheck("position_increment_gap", b -> b.field("position_increment_gap", 10));

        checker.registerConflictCheck("norms", fieldMapping(b -> {
            b.field("type", "text");
            b.field("norms", false);
        }), fieldMapping(b -> {
            b.field("type", "text");
            b.field("norms", true);
        }));
        checker.registerConflictCheck("norms", fieldMapping(b -> {
            b.field("type", "text");
            b.field("norms", true);
        }), fieldMapping(b -> {
            b.field("type", "text");
            b.field("norms", false);
        }));

    }

    @Override
    protected IndexAnalyzers createIndexAnalyzers(IndexSettings indexSettings) {
        NamedAnalyzer dflt = new NamedAnalyzer(
            "default",
            AnalyzerScope.INDEX,
            new StandardAnalyzer(),
            TextFieldMapper.Defaults.POSITION_INCREMENT_GAP
        );
        NamedAnalyzer standard = new NamedAnalyzer("standard", AnalyzerScope.INDEX, new StandardAnalyzer());
        NamedAnalyzer keyword = new NamedAnalyzer("keyword", AnalyzerScope.INDEX, new KeywordAnalyzer());
        NamedAnalyzer whitespace = new NamedAnalyzer("whitespace", AnalyzerScope.INDEX, new WhitespaceAnalyzer());
        NamedAnalyzer stop = new NamedAnalyzer(
            "my_stop_analyzer",
            AnalyzerScope.INDEX,
            new CustomAnalyzer(
                new StandardTokenizerFactory(indexSettings, null, "standard", indexSettings.getSettings()),
                new CharFilterFactory[0],
                new TokenFilterFactory[] { new TokenFilterFactory() {
                    @Override
                    public String name() {
                        return "stop";
                    }

                    @Override
                    public TokenStream create(TokenStream tokenStream) {
                        return new StopFilter(tokenStream, EnglishAnalyzer.ENGLISH_STOP_WORDS_SET);
                    }

                    @Override
                    public Object sharingKey() {
                        return this;
                    }
                } }
            )
        );
        return IndexAnalyzers.of(
            Map.of("default", dflt, "standard", standard, "keyword", keyword, "whitespace", whitespace, "my_stop_analyzer", stop),
            Map.of("lowercase", new NamedAnalyzer("lowercase", AnalyzerScope.INDEX, new LowercaseNormalizer()))
        );
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", "text");
    }

    public void testExplicitDocValuesFalseMatchesDefault() throws IOException {
        assertExplicitDocValuesFalseMatchesDisabledDefault();
    }

    public void testDefaults() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        assertEquals(Strings.toString(fieldMapping(this::minimalMapping)), mapper.mappingSource().toString());

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertEquals("1234", fields.get(0).stringValue());
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.omitNorms(), equalTo(false));
        assertTrue(fieldType.tokenized());
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.NONE, fieldType.docValuesType());
    }

    public void testStoreParameterDefaults() throws IOException {
        var timeSeriesIndexMode = randomBoolean();
        var isStored = randomBoolean();
        var hasKeywordFieldForSyntheticSource = randomBoolean();

        var indexSettingsBuilder = getIndexSettingsBuilder();
        if (timeSeriesIndexMode) {
            indexSettingsBuilder.put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dimension")
                .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2000-01-08T23:40:53.384Z")
                .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2106-01-08T23:40:53.384Z");
        }
        var indexSettings = indexSettingsBuilder.build();

        var mapping = mapping(b -> {
            b.startObject("field");
            b.field("type", "text");
            if (isStored) {
                b.field("store", isStored);
            }
            if (hasKeywordFieldForSyntheticSource) {
                b.startObject("fields");
                b.startObject("keyword");
                b.field("type", "keyword");
                b.endObject();
                b.endObject();
            }
            b.endObject();

            if (timeSeriesIndexMode) {
                b.startObject("@timestamp");
                b.field("type", "date");
                b.endObject();
                b.startObject("dimension");
                b.field("type", "keyword");
                b.field("time_series_dimension", "true");
                b.endObject();
            }
        });
        IndexVersion bwcVersion = IndexVersions.MAPPER_TEXT_MATCH_ONLY_MULTI_FIELDS_DEFAULT_NOT_STORED;
        DocumentMapper mapper = createMapperService(bwcVersion, indexSettings, () -> true, mapping).documentMapper();

        var source = source(TimeSeriesRoutingHashFieldMapper.DUMMY_ENCODED_VALUE, b -> {
            b.field("field", "1234");
            if (timeSeriesIndexMode) {
                b.field("@timestamp", "2000-10-10T23:40:53.384Z");
                b.field("dimension", "dimension1");
            }
        }, null);
        ParsedDocument doc = mapper.parse(source);
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        if (isStored || (timeSeriesIndexMode && hasKeywordFieldForSyntheticSource == false)) {
            assertTrue(fieldType.stored());
        } else {
            assertFalse(fieldType.stored());
        }
    }

    public void testStoring() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.endObject();
        });

        // when
        DocumentMapper mapper = createMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the field shouldn't be stored anywhere, only indexed
        FieldStorageVerifier.forField("name", doc.rootDoc()).verify();

        // the value for the field should be in regular _source since synthetic source is not enabled
        List<IndexableField> sourceFields = doc.rootDoc().getFields("_source");
        assertThat(sourceFields, hasSize(1));
    }

    public void testStoringWhenStoreIsSet() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.field("store", true);
            b.endObject();
        });

        // when
        DocumentMapper mapper = createMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to be set
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(true));

        // the field to be stored in a stored field since store was explicitly set
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectStoredField().verify();

        // the value for the field should be in regular _source since synthetic source is not enabled
        List<IndexableField> sourceFields = doc.rootDoc().getFields("_source");
        assertThat(sourceFields, hasSize(1));
    }

    public void testStoringWhenSyntheticSourceIsEnabled() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.endObject();
        });

        // when
        DocumentMapper mapper = createSytheticSourceMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the field should be stored in a fallback stored field (name._original)
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectStoredField().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledInLogsDbIndices() throws IOException {
        // given
        var indexSettingsBuilder = getIndexSettingsBuilder().put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic")
            .put(IndexSettings.MODE.getKey(), "logsdb");
        var indexSettings = indexSettingsBuilder.build();

        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.endObject();
        });

        // when
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();

        // then
        var source = source(b -> {
            b.field("@timestamp", "2024-01-01T00:00:00Z");
            b.field("name", "quick brown fox");
        });
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the field should be stored in binary doc values (name._original)
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledInLegacyIndexVersion() throws IOException {
        // given
        var indexSettings = getIndexSettingsBuilder().put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic").build();

        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.endObject();
        });

        // when
        IndexVersion bwcIndexVersion = IndexVersions.MAPPER_TEXT_MATCH_ONLY_MULTI_FIELDS_DEFAULT_NOT_STORED;
        DocumentMapper mapper = createMapperService(bwcIndexVersion, indexSettings, mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to true since synthetic source is enabled
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(true));

        // the field should be stored in a fallback stored field named._original
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectStoredField().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndStoreIsSet() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.field("store", true);
            b.endObject();
        });

        // when
        DocumentMapper mapper = createSytheticSourceMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to be set
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(true));

        // the field should be stored in a stored field since store was explicitly set
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectStoredField().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testDocValuesEnabledWithIndexing() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "text");
            b.field("doc_values", true);
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "test value")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");

        // text field with doc_values creates 2 fields: one for the inverted index, one for doc_values
        assertEquals(2, fields.size());

        // Check that we have both an indexed field and a doc_values field
        boolean hasIndexedField = false;
        boolean hasDocValuesField = false;
        for (IndexableField field : fields) {
            if (field.fieldType().docValuesType() == DocValuesType.BINARY) {
                hasDocValuesField = true;
            }
            if (field.fieldType().indexOptions() != IndexOptions.NONE) {
                hasIndexedField = true;
            }
        }
        assertTrue("Should have an indexed field", hasIndexedField);
        assertTrue("Should have a doc_values field", hasDocValuesField);

        TextFieldMapper textMapper = (TextFieldMapper) mapper.mappers().getMapper("field");
        assertTrue(textMapper.fieldType().hasDocValues());
        assertTrue(textMapper.fieldType().usesBinaryDocValues());
    }

    /**
     * Whether a null element keeps its place, by index version: the newest version that still keeps it does, and the current one drops
     * it.
     */
    private static Map<IndexVersion, Boolean> columnarNullKeptByVersion() {
        return Map.of(
            IndexVersion.current(),
            false,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS),
            true
        );
    }

    private MapperService columnarTextMapper(IndexVersion version) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        return createMapperService(
            version,
            settings,
            mapping(b -> b.startObject("field").field("type", "text").field("doc_values", true).endObject())
        );
    }

    public void testColumnarArrayOrderRoundTrip() throws IOException {
        String v1 = randomAlphanumericOfLength(4);
        String v2 = randomAlphanumericOfLength(4);
        String v3 = randomAlphanumericOfLength(4);
        for (Map.Entry<IndexVersion, Boolean> nullKept : columnarNullKeptByVersion().entrySet()) {
            MapperService mapper = columnarTextMapper(nullKept.getKey());
            // Duplicate v2 and an interleaved null: sorted-deduped doc-values order would reorder/collapse them; the in-order binary doc
            // values must restore arrival order and the duplicate.
            String nullElement = nullKept.getValue() ? "null," : "";
            assertThat(
                syntheticSource(mapper, b -> b.array("field", v2, v1, null, v3, v2)),
                containsString("\"field\":[\"" + v2 + "\",\"" + v1 + "\"," + nullElement + "\"" + v3 + "\",\"" + v2 + "\"]")
            );
        }
    }

    /**
     * A value longer than Lucene's max term length is stored directly in the binary doc values in columnar mode rather than spilling to the
     * fallback field, so it keeps its position in the array (alongside a null that an older index keeps) instead of being reordered
     * relative to the shorter values.
     */
    public void testColumnarArrayOrderWithValueExceedMaxTermLength() throws IOException {
        String shortValue = randomAlphanumericOfLength(4);
        String longValue = randomAlphanumericOfLength(40000); // exceeds IndexWriter.MAX_TERM_LENGTH (32766)
        for (Map.Entry<IndexVersion, Boolean> nullKept : columnarNullKeptByVersion().entrySet()) {
            MapperService mapper = columnarTextMapper(nullKept.getKey());
            String nullElement = nullKept.getValue() ? "null," : "";
            assertThat(
                syntheticSource(mapper, b -> b.array("field", longValue, null, shortValue)),
                containsString("\"field\":[\"" + longValue + "\"," + nullElement + "\"" + shortValue + "\"]")
            );
        }
    }

    public void testDocValuesEnabledWithoutIndexing() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "text");
            b.field("index", false);
            b.field("doc_values", true);
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "test value")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");

        // text field with doc_values and index disabled creates only 1 field: doc_values
        assertEquals(1, fields.size());

        // Check that we only have a doc_values field (no indexed field)
        boolean hasIndexedField = false;
        boolean hasDocValuesField = false;
        for (IndexableField field : fields) {
            if (field.fieldType().docValuesType() == DocValuesType.BINARY) {
                hasDocValuesField = true;
            }
            if (field.fieldType().indexOptions() != IndexOptions.NONE) {
                hasIndexedField = true;
            }
        }
        assertFalse("Should not have an indexed field", hasIndexedField);
        assertTrue("Should have a doc_values field", hasDocValuesField);

        TextFieldMapper textMapper = (TextFieldMapper) mapper.mappers().getMapper("field");
        assertTrue(textMapper.fieldType().hasDocValues());
        assertTrue(textMapper.fieldType().usesBinaryDocValues());
    }

    /**
     * Text field doc_values have always used the SeparateCount format (with a parallel .counts numeric doc values field) since their
     * introduction in 9.4.0. This test pins that contract for the current index version.
     */
    public void testDocValuesUsesSeparateCountFormat() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "text");
            b.field("index", false);
            b.field("doc_values", true);
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", randomAlphanumericOfLength(10))));

        assertFalse(
            "primary text doc_values must be written in SeparateCount format (with .counts companion) for the current index version",
            doc.rootDoc().getFields("field.counts").isEmpty()
        );
    }

    /**
     * Text field doc_values were introduced in 9.4.0 using the SeparateCount format. Regardless of indexCreatedVersion, the primary doc
     * values write path must produce SeparateCount output so the read path
     * (AbstractBinaryDocValuesQuery / BytesRefsFromBinaryMultiSeparateCountBlockLoader) can decode it.
     */
    public void testDocValuesUsesSeparateCountFormatForPreviousIndexVersion() throws IOException {
        IndexVersion legacyVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES);
        DocumentMapper mapper = createMapperService(legacyVersion, fieldMapping(b -> {
            b.field("type", "text");
            b.field("index", false);
            b.field("doc_values", true);
        })).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", randomAlphanumericOfLength(10))));

        assertFalse(
            "primary text doc_values must be written in SeparateCount format (with .counts companion) even for legacy index versions",
            doc.rootDoc().getFields("field.counts").isEmpty()
        );
    }

    public void testDocValuesDisabledByDefault() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "text")));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "test value")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());

        // Verify that doc_values are disabled by default
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertEquals(DocValuesType.NONE, fieldType.docValuesType());
        TextFieldMapper textMapper = (TextFieldMapper) mapper.mappers().getMapper("field");
        assertFalse(textMapper.fieldType().hasDocValues());
    }

    public void testDocValuesHighCardinality() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "text")));
        TextFieldMapper mapper = (TextFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertTrue(mapper.fieldType().hasDocValues());
        assertTrue(mapper.fieldType().usesBinaryDocValues());
    }

    public void testDocValuesSerialized() throws IOException {
        // doc_values = true should be serialized
        MapperService mapperWithTrue = createMapperService(fieldMapping(b -> {
            b.field("type", "text");
            b.field("index", false);
            b.field("doc_values", true);
        }));

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        mappingToXContent(mapperWithTrue, builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        String mappingString = Strings.toString(builder);

        assertTrue(mappingString.contains("doc_values"));

        // when doc_values is not specified (default), it should not be serialized
        MapperService mapperWithDefault = createMapperService(fieldMapping(b -> { b.field("type", "text"); }));

        builder = XContentFactory.jsonBuilder();
        builder.startObject();
        mappingToXContent(mapperWithDefault, builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        mappingString = Strings.toString(builder);

        assertFalse(mappingString.contains("doc_values"));
    }

    public void testDocValuesWithAggregations() throws IOException {
        // when doc_values are enabled, the field should be aggregatable without enabling fielddata
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "text");
            b.field("index", false);
            b.field("doc_values", true);
        }));

        TextFieldType fieldType = (TextFieldType) mapperService.fieldType("field");
        assertTrue(fieldType.isAggregatable());
    }

    public void testFieldDataUsesDocValues() throws Exception {
        // when doc_values are enabled, fielddataBuilder should use doc values
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "text");
            b.field("index", false);
            b.field("doc_values", true);
        }));

        TextFieldType fieldType = (TextFieldType) mapperService.fieldType("field");
        assertTrue(fieldType.hasDocValues());

        // verify that we can build fielddata from doc values
        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(mapperService.documentMapper().parse(source(b -> b.field("field", "test value"))).rootDoc());
        }, reader -> {
            FieldDataContext ctx = new FieldDataContext(
                "test",
                null,
                () -> null,
                Set::of,
                () -> false,
                MappedFieldType.FielddataOperation.SEARCH
            );
            IndexFieldData<?> fieldData = fieldType.fielddataBuilder(ctx).build(null, null);
            assertNotNull(fieldData);

            LeafFieldData leafData = fieldData.load(reader.leaves().get(0));
            SortableBinaryDocValues values = leafData.getBytesValues();
            assertTrue(values.advanceExact(0));
            assertEquals(new BytesRef("test value"), values.nextValue());
        });
    }

    public void testDocValuesMultiValueWithIndexing() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "text");
            b.field("doc_values", true);
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "potato1 tomato1", "potato2 tomato2", "potato3 tomato3")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");

        // should have 3 indexed fields + 1 binary doc_values field (HIGH cardinality stores all values in one field)
        assertEquals(4, fields.size());

        // doc_value count should be 1 since HIGH cardinality uses binary doc values which stores all values together
        long docValuesCount = fields.stream().filter(f -> f.fieldType().docValuesType() == DocValuesType.BINARY).count();
        assertEquals(1, docValuesCount);
    }

    public void testDocValuesMultiValueWithoutIndexing() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "text");
            b.field("index", false);
            b.field("doc_values", true);
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "potato1 tomato1", "potato2 tomato2", "potato3 tomato3")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");

        // should have only 1 binary doc_values field (no indexed fields when index is disabled)
        assertEquals(1, fields.size());

        // doc_value count should be 1 since HIGH cardinality uses binary doc values which stores all values together
        long docValuesCount = fields.stream().filter(f -> f.fieldType().docValuesType() == DocValuesType.BINARY).count();
        assertEquals(1, docValuesCount);
    }

    public void testColumnarSingleValueFormatViaColumnBatch() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "text").field("multi_value", false)));

        withColumnBatch(mapperService, "{\"field\":\"hello\"}", batch -> {
            // Collect all columns emitted for "field" and "field.counts".
            BinaryColumn dvColumn = null;
            BinaryColumn termsColumn = null;
            boolean countsColumnFound = false;
            for (Column column : batch.columns()) {
                if (("field" + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX).equals(column.name())) {
                    countsColumnFound = true;
                } else if ("field".equals(column.name())) {
                    if (column.fieldType().docValuesType() == DocValuesType.BINARY
                        && column.fieldType().indexOptions() == IndexOptions.NONE) {
                        dvColumn = (BinaryColumn) column;
                    } else if (column.fieldType().indexOptions() != IndexOptions.NONE) {
                        termsColumn = (BinaryColumn) column;
                    }
                }
            }

            assertFalse("multi_value=false columnar text must not write a .counts field", countsColumnFound);

            // Doc-values column assertions.
            assertNotNull("multi_value=false columnar text must write a binary DV column", dvColumn);
            assertThat(dvColumn.fieldType(), sameInstance(ColumnarBinaryDocValuesField.TYPE));
            assertFalse("DV column must not be stored", dvColumn.fieldType().stored());
            ObjectTupleCursor<BytesRef> dvCursor = dvColumn.tuples();
            assertEquals(0, dvCursor.nextDoc());
            assertEquals("columnar text must encode the value in a columnar payload", new BytesRef("\u0001\u0006hello"), dvCursor.value());

            assertEquals(DocIdSetIterator.NO_MORE_DOCS, dvCursor.nextDoc());

            // Terms (indexed) column assertions.
            assertNotNull("multi_value=false columnar text must write an indexed terms column", termsColumn);
            assertTrue("terms column must be tokenized", termsColumn.fieldType().tokenized());
            assertEquals("terms column must use DOCS in strictly columnar mode", IndexOptions.DOCS, termsColumn.fieldType().indexOptions());
            assertEquals("terms column must have no doc values", DocValuesType.NONE, termsColumn.fieldType().docValuesType());
            assertFalse("terms column must not be stored", termsColumn.fieldType().stored());
            ObjectTupleCursor<BytesRef> termsCursor = termsColumn.tuples();
            assertEquals(0, termsCursor.nextDoc());
            assertEquals(new BytesRef("hello"), termsCursor.value());
            assertEquals(DocIdSetIterator.NO_MORE_DOCS, termsCursor.nextDoc());
        });
    }

    public void testColumnarMultiValueFormatViaColumnBatch() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "text")));

        withColumnBatch(mapperService, "{\"field\":[\"a\",\"b\"]}", batch -> {
            // Collect all three columns emitted for "field" and "field.counts".
            BinaryColumn dvColumn = null;
            BinaryColumn termsColumn = null;
            LongColumn countsColumn = null;
            for (Column column : batch.columns()) {
                if (("field" + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX).equals(column.name())) {
                    countsColumn = (LongColumn) column;
                } else if ("field".equals(column.name())) {
                    if (column.fieldType().docValuesType() == DocValuesType.BINARY
                        && column.fieldType().indexOptions() == IndexOptions.NONE) {
                        dvColumn = (BinaryColumn) column;
                    } else if (column.fieldType().indexOptions() != IndexOptions.NONE) {
                        termsColumn = (BinaryColumn) column;
                    }
                }
            }

            // Doc-values column: ArrayOrderInlineNull blob for ["a", "b"].
            assertNotNull("multi_value=true columnar text must write a binary DV column", dvColumn);
            assertThat(
                "multi-value DV field type must match CustomDocValuesField.TYPE",
                dvColumn.fieldType(),
                sameInstance(CustomDocValuesField.TYPE)
            );
            ObjectTupleCursor<BytesRef> dvCursor = dvColumn.tuples();
            assertEquals(0, dvCursor.nextDoc());
            assertEquals(
                "columnar text array must encode the correct columnar payload",
                new BytesRef("\u0002\u0002a\u0002b"),
                dvCursor.value()
            );
            assertEquals(DocIdSetIterator.NO_MORE_DOCS, dvCursor.nextDoc());

            // No .counts column: the payload carries its own slot count.
            assertNull("columnar payload must not write a .counts column", countsColumn);

            // Terms column: one entry per value in array order.
            assertNotNull("multi_value=true columnar text must write an indexed terms column", termsColumn);
            assertTrue("terms column must be tokenized", termsColumn.fieldType().tokenized());
            ObjectTupleCursor<BytesRef> termsCursor = termsColumn.tuples();
            assertEquals(0, termsCursor.nextDoc());
            assertEquals(new BytesRef("a"), termsCursor.value());
            assertEquals(0, termsCursor.nextDoc());
            assertEquals(new BytesRef("b"), termsCursor.value());
            assertEquals(DocIdSetIterator.NO_MORE_DOCS, termsCursor.nextDoc());
        });
    }

    /**
     * Drives {@code field}'s leaf {@link FieldMapper#mapColumnBatch} over a single-document ESCF
     * batch encoded from {@code source}, then hands the emitted {@link ColumnBatch} to
     * {@code assertions}. Unlike {@code mapper.parse(...)}, this exercises the columnar
     * batch-indexing path rather than the row / document-based path.
     */
    private void withColumnBatch(MapperService mapperService, String source, CheckedConsumer<ColumnBatch, Exception> assertions)
        throws Exception {
        BytesReference sourceBytes = new BytesArray(source);
        IndexRequest[] requests = { new IndexRequest("index").id("doc1").source(sourceBytes, XContentType.JSON) };
        try (
            BatchMappingContext ctx = new BatchMappingContext(
                EngineTestCase.initFromRequests(requests),
                mapperService.mappingLookup(),
                mapperService.getIndexSettings(),
                new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY))
            );
            EscfBatch escfBatch = EscfEncoder.encode(List.of(sourceBytes), XContentType.JSON)
        ) {
            FieldMapper fieldMapper = (FieldMapper) mapperService.mappingLookup().getMapper("field");
            fieldMapper.mapColumnBatch(ctx, escfBatch.column(0));
            // columns() freezes the context; must be called after mapColumnBatch and before close.
            assertions.accept(ctx.columns().toColumnBatch());
        }
    }

    public void testDocValuesHighCardinalityMultiValue() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "text")));

        TextFieldType fieldType = (TextFieldType) mapperService.fieldType("field");
        assertTrue(fieldType.hasDocValues());
        assertTrue(fieldType.usesBinaryDocValues());

        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(mapperService.documentMapper().parse(source(b -> b.array("field", "value1", "value2"))).rootDoc());
        }, reader -> {
            FieldDataContext ctx = new FieldDataContext(
                "test",
                null,
                () -> null,
                Set::of,
                () -> false,
                MappedFieldType.FielddataOperation.SEARCH
            );
            IndexFieldData<?> fieldData = fieldType.fielddataBuilder(ctx).build(null, null);
            assertNotNull(fieldData);

            LeafFieldData leafData = fieldData.load(reader.leaves().get(0));
            SortableBinaryDocValues values = leafData.getBytesValues();
            assertTrue(values.advanceExact(0));
            assertEquals(2, values.docValueCount());
            assertEquals(new BytesRef("value1"), values.nextValue());
            assertEquals(new BytesRef("value2"), values.nextValue());
        });
    }

    public void testSyntheticSourceWithDocValues() throws IOException {
        MapperService mapperService = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "text").field("index", false).field("doc_values", true))
        );

        var syntheticSource = syntheticSource(mapperService, b -> b.field("field", "test value"));
        assertEquals("{\"field\":\"test value\"}", syntheticSource);
    }

    public void testSyntheticSourceWithDocValuesMultiValue() throws IOException {
        MapperService mapperService = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "text").field("index", false).field("doc_values", true))
        );

        var syntheticSource = syntheticSource(mapperService, b -> b.array("field", "value1", "value2"));
        assertEquals("{\"field\":[\"value1\",\"value2\"]}", syntheticSource);
    }

    public void testSyntheticSourceWithDocValuesHighCardinality() throws IOException {
        MapperService mapperService = createColumnarModeMapperService(fieldMapping(b -> b.field("type", "text")));

        var syntheticSource = syntheticSource(mapperService, b -> b.array("field", "value1", "value2"));
        assertEquals("{\"field\":[\"value1\",\"value2\"]}", syntheticSource);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndThereIsAKeywordMultiField() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.endObject();
            b.endObject();
            b.endObject();
        });

        // when
        DocumentMapper mapper = createSytheticSourceMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the field not to be stored by its corresponding field mapper, but...
        FieldStorageVerifier.forField("name", doc.rootDoc()).verify();

        // by the keyword multi field, since keywords have doc_values by default
        FieldStorageVerifier.forField("name.keyword", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndThereIsAKeywordMultiFieldInLegacyIndexVersion() throws IOException {
        // given
        var indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic");
        var indexSettings = indexSettingsBuilder.build();

        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.endObject();
            b.endObject();
            b.endObject();
        });

        IndexVersion beforeVersion = IndexVersions.INDEX_INT_SORT_INT_TYPE;
        DocumentMapper mapper = createMapperService(beforeVersion, indexSettings, mapping).documentMapper();

        // when
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // then

        // expect store to default to false since the keyword field acts a synthetic source delegate
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the field should not to be stored by its corresponding field mapper, but...
        FieldStorageVerifier.forField("name", doc.rootDoc()).verify();

        // by the keyword multi field, since keywords have doc_values by default
        FieldStorageVerifier.forField("name.keyword", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndThereIsAKeywordMultiFieldAndStoreIsSet() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.field("store", true);
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.endObject();
            b.endObject();
            b.endObject();
        });

        // when
        DocumentMapper mapper = createSytheticSourceMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to be set
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(true));

        // the field should be double stored:

        // the field should be stored in a stored field since store was explicitly set
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectStoredField().verify();

        // the field should also be stored by the keyword multi field since it'll have doc values by default
        FieldStorageVerifier.forField("name.keyword", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndThereIsAKeywordMultiFieldAndValueExceedsIgnoreAbove() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.field("ignore_above", 5);
            b.endObject();
            b.endObject();
            b.endObject();
        });

        // when
        DocumentMapper mapper = createSytheticSourceMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the field should be stored in a fallback stored field (name._original) since the keyword cannot act as the delegate
        // due to the value exceeding ignore_above
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectStoredField().verify();

        // there should be nothing stored by the keyword multi field since the value exceeds ignore_above
        FieldStorageVerifier.forField("name.keyword", doc.rootDoc()).verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndThereIsAKeywordMultiFieldAndValueExceedsIgnoreAboveInLogsDbIndices()
        throws IOException {
        // given
        var indexSettingsBuilder = getIndexSettingsBuilder().put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic")
            .put(IndexSettings.MODE.getKey(), "logsdb");
        var indexSettings = indexSettingsBuilder.build();

        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.field("ignore_above", 5);
            b.endObject();
            b.endObject();
            b.endObject();
        });

        // when
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();

        // then
        var source = source(b -> {
            b.field("@timestamp", "2024-01-01T00:00:00Z");
            b.field("name", "quick brown fox");
        });
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // logsdb indices use binary doc values
        // the field should be stored in binary doc values (name._original) since the keyword cannot act as the delegate
        // due to the value exceeding ignore_above
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectDocValues().verify();

        // there should be nothing stored by the keyword multi field since the value exceeds ignore_above
        FieldStorageVerifier.forField("name.keyword", doc.rootDoc()).verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndThereIsAKeywordMultiFieldAndValueDoesNotExceedIgnoreAbove() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.field("ignore_above", 50);
            b.endObject();
            b.endObject();
            b.endObject();
        });

        // when
        DocumentMapper mapper = createSytheticSourceMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the field should not to be stored by its corresponding field mapper, but...
        FieldStorageVerifier.forField("name", doc.rootDoc()).verify();

        // by its delegate keyword field
        FieldStorageVerifier.forField("name.keyword", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoreParameterDefaultsSyntheticSourceTextFieldIsMultiField() throws IOException {
        // given
        var indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic");
        var indexSettings = indexSettingsBuilder.build();

        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("text");
            b.field("type", "text");
            b.endObject();
            b.endObject();
            b.endObject();
        });

        // when
        IndexVersion bwcIndexVersion = IndexVersions.MAPPER_TEXT_MATCH_ONLY_MULTI_FIELDS_DEFAULT_NOT_STORED;
        DocumentMapper mapper = createMapperService(bwcIndexVersion, indexSettings, mapping).documentMapper();

        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("name.text");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the text multi-field should not store anything - the parent keyword field handles storage
        FieldStorageVerifier.forField("name.text", doc.rootDoc()).verify();

        // the parent keyword field should store in doc values
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoreParameterDefaultsSyntheticSourceTextFieldIsMultiFieldBwc() throws IOException {
        var indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic");
        var indexSettings = indexSettingsBuilder.build();

        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("text");
            b.field("type", "text");
            b.endObject();
            b.endObject();
            b.endObject();
        });
        IndexVersion beforeVersion = IndexVersions.INDEX_INT_SORT_INT_TYPE;
        DocumentMapper mapper = createMapperService(beforeVersion, indexSettings, mapping).documentMapper();

        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("name.text");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(true));

        // this is double stored, but we expect it to be in legacy index versions:

        // in legacy index versions, the text multi-field was stored as a stored field
        FieldStorageVerifier.forField("name.text", doc.rootDoc()).expectStoredField().verify();

        // the parent keyword field should store in doc values
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectDocValues().verify();
    }

    /**
     * Before {@code KEYWORD_MULTI_FIELDS_NOT_STORED_WHEN_IGNORED} the default of {@code store} depends on whether a keyword
     * multi-field can hold the original value. A normalized keyword that skips storing it can, so the builder serialization
     * has to agree with the mapper serialization about it.
     */
    public void testNormalizedKeywordMultiFieldSkippingOriginalValueOnOldIndex() throws IOException {
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.field("normalizer", "lowercase");
            b.field("normalizer_skip_store_original_value", true);
            b.endObject();
            b.endObject();
            b.endObject();
        });
        var indexSettings = getIndexSettingsBuilder().put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic").build();
        DocumentMapper mapper = createMapperService(IndexVersions.IGNORED_SOURCE_COALESCED_ENTRIES, indexSettings, () -> true, mapping)
            .documentMapper();
        assertFalse(((TextFieldMapper) mapper.mappers().getMapper("name")).fieldType().isStored());
        // mappings persisted before this keyword counted as compatible have an explicit store, and keep it
        assertThat(mapper.mappingSource().string(), containsString("\"store\":false"));
    }

    public void testDoesNotDelegateSyntheticSourceForNormalizedKeywordMultiFieldWhenStoreOriginalValue() throws IOException {
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.field("store", false);
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.field("normalizer", "lowercase");
            b.field("normalizer_skip_store_original_value", false);
            b.endObject();
            b.endObject();
            b.endObject();
        });
        MapperService mapperService = createSytheticSourceMapperService(mapping);
        DocumentMapper mapper = mapperService.documentMapper();

        var source = source(b -> b.field("name", "QUICK Brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect the original, non-normalized value to be stored in a stored field (name._original)
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectStoredField().verify();

        assertIgnoredSourceIsEmpty(doc);

        // verify that source is synthesized correctly
        assertThat(syntheticSource(mapperService, b -> b.field("name", "QUICK Brown fox")), equalTo("{\"name\":\"QUICK Brown fox\"}"));
    }

    public void testDoesNotDelegateSyntheticSourceForNormalizedKeywordMultiFieldWhenStoreOriginalValueInLogsDbIndices() throws IOException {
        // given
        var indexSettingsBuilder = getIndexSettingsBuilder().put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic")
            .put(IndexSettings.MODE.getKey(), "logsdb");
        var indexSettings = indexSettingsBuilder.build();

        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.field("store", false);
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.field("normalizer", "lowercase");
            b.field("normalizer_skip_store_original_value", false);
            b.endObject();
            b.endObject();
            b.endObject();
        });
        MapperService mapperService = createMapperService(indexSettings, mapping);
        DocumentMapper mapper = mapperService.documentMapper();

        // when
        var source = source(b -> {
            b.field("@timestamp", "2024-01-01T00:00:00Z");
            b.field("name", "quick brown fox");
        });
        ParsedDocument doc = mapper.parse(source);

        // then

        // expect the original, non-normalized value to be stored in binary doc values (name._original)
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);

        // verify that source is synthesized correctly
        assertThat(syntheticSource(mapperService, b -> {
            b.field("@timestamp", "2024-01-01T00:00:00Z");
            b.field("name", "QUICK Brown fox");
        }), equalTo("{\"@timestamp\":\"2024-01-01T00:00:00.000Z\",\"name\":\"QUICK Brown fox\"}"));
    }

    public void testDelegatesSyntheticSourceForNormalizedKeywordMultiFieldWhenSkipStoreOriginalValue() throws IOException {
        var indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic");
        var indexSettings = indexSettingsBuilder.build();

        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "text");
            b.field("store", false);
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.field("normalizer", "lowercase");
            b.field("normalizer_skip_store_original_value", true);
            b.endObject();
            b.endObject();
            b.endObject();
        });
        MapperService mapperService = createMapperService(indexSettings, mapping);
        DocumentMapper mapper = mapperService.documentMapper();

        var source = source(b -> b.field("name", "QUICK Brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // the field not to be stored by its corresponding field mapper, but...
        FieldStorageVerifier.forField("name", doc.rootDoc()).verify();

        // by the keyword multi field, since keywords have doc_values by default
        FieldStorageVerifier.forField("name.keyword", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);

        assertThat(syntheticSource(mapperService, b -> b.field("name", "QUICK Brown fox")), equalTo("{\"name\":\"quick brown fox\"}"));
    }

    public void testBWCSerialization() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "text");
            b.field("fielddata", true);
            b.startObject("fields");
            {
                b.startObject("subfield").field("type", "long").endObject();
            }
            b.endObject();
        }));

        assertEquals("""
            {"_doc":{"properties":{"field":{"type":"text","fields":{"subfield":{"type":"long"}},\
            "fielddata":true}}}}""", mapperService.documentMapper().mappingSource().string());
    }

    public void testEnableStore() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "text").field("store", true)));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertTrue(fields.get(0).fieldType().stored());

        // we enabled store, so the field should be stored in a stored field
        FieldStorageVerifier.forField("field", doc.rootDoc()).expectStoredField().verify();
    }

    public void testDisableNorms() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "text").field("norms", false)));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertTrue(fields.get(0).fieldType().omitNorms());
    }

    public void testIndexOptions() throws IOException {
        Map<String, IndexOptions> supportedOptions = new HashMap<>();
        supportedOptions.put("docs", IndexOptions.DOCS);
        supportedOptions.put("freqs", IndexOptions.DOCS_AND_FREQS);
        supportedOptions.put("positions", IndexOptions.DOCS_AND_FREQS_AND_POSITIONS);
        supportedOptions.put("offsets", IndexOptions.DOCS_AND_FREQS_AND_POSITIONS_AND_OFFSETS);

        XContentBuilder mapping = XContentFactory.jsonBuilder().startObject().startObject("type").startObject("properties");
        for (String option : supportedOptions.keySet()) {
            mapping.startObject(option).field("type", "text").field("index_options", option).endObject();
        }
        mapping.endObject().endObject().endObject();

        DocumentMapper mapper = createDocumentMapper(mapping);
        String serialized = mapper.mappingSource().string();
        assertThat(serialized, containsString("""
            "offsets":{"type":"text","index_options":"offsets"}"""));
        assertThat(serialized, containsString("""
            "freqs":{"type":"text","index_options":"freqs"}"""));
        assertThat(serialized, containsString("""
            "docs":{"type":"text","index_options":"docs"}"""));

        ParsedDocument doc = mapper.parse(source(b -> {
            for (String option : supportedOptions.keySet()) {
                b.field(option, "1234");
            }
        }));

        for (Map.Entry<String, IndexOptions> entry : supportedOptions.entrySet()) {
            String field = entry.getKey();
            IndexOptions options = entry.getValue();
            List<IndexableField> fields = doc.rootDoc().getFields(field);
            assertEquals(1, fields.size());
            assertEquals(options, fields.get(0).fieldType().indexOptions());
        }
    }

    public void testDefaultPositionIncrementGap() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.array("field", new String[] { "a", "b" })));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        assertEquals("a", fields.get(0).stringValue());
        assertEquals("b", fields.get(1).stringValue());

        withLuceneIndex(mapperService, iw -> iw.addDocument(doc.rootDoc()), reader -> {
            TermsEnum terms = getOnlyLeafReader(reader).terms("field").iterator();
            assertTrue(terms.seekExact(new BytesRef("b")));
            PostingsEnum postings = terms.postings(null, PostingsEnum.POSITIONS);
            assertEquals(0, postings.nextDoc());
            assertEquals(TextFieldMapper.Defaults.POSITION_INCREMENT_GAP + 1, postings.nextPosition());
        });
    }

    public void testDefaultPositionIncrementGapOnSubfields() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "text");
            b.field("index_phrases", true);
            b.startObject("index_prefixes").endObject();
        }));

        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.array("field", "aargle bargle", "foo bar")));
        withLuceneIndex(mapperService, iw -> iw.addDocument(doc.rootDoc()), reader -> {
            TermsEnum phraseTerms = getOnlyLeafReader(reader).terms("field._index_phrase").iterator();
            assertTrue(phraseTerms.seekExact(new BytesRef("foo bar")));
            PostingsEnum phrasePostings = phraseTerms.postings(null, PostingsEnum.POSITIONS);
            assertEquals(0, phrasePostings.nextDoc());
            assertEquals(TextFieldMapper.Defaults.POSITION_INCREMENT_GAP + 2, phrasePostings.nextPosition());

            TermsEnum prefixTerms = getOnlyLeafReader(reader).terms("field._index_prefix").iterator();
            assertTrue(prefixTerms.seekExact(new BytesRef("foo")));
            PostingsEnum prefixPostings = prefixTerms.postings(null, PostingsEnum.POSITIONS);
            assertEquals(0, prefixPostings.nextDoc());
            assertEquals(TextFieldMapper.Defaults.POSITION_INCREMENT_GAP + 2, prefixPostings.nextPosition());
        });
    }

    public void testPositionIncrementGap() throws IOException {
        final int positionIncrementGap = randomIntBetween(1, 1000);
        MapperService mapperService = createMapperService(
            fieldMapping(b -> b.field("type", "text").field("position_increment_gap", positionIncrementGap))
        );
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.array("field", new String[] { "a", "b" })));

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        assertEquals("a", fields.get(0).stringValue());
        assertEquals("b", fields.get(1).stringValue());

        withLuceneIndex(mapperService, iw -> iw.addDocument(doc.rootDoc()), reader -> {
            TermsEnum terms = getOnlyLeafReader(reader).terms("field").iterator();
            assertTrue(terms.seekExact(new BytesRef("b")));
            PostingsEnum postings = terms.postings(null, PostingsEnum.POSITIONS);
            assertEquals(0, postings.nextDoc());
            assertEquals(positionIncrementGap + 1, postings.nextPosition());
        });
    }

    public void testPositionIncrementGapOnSubfields() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "text");
            b.field("position_increment_gap", 10);
            b.field("index_phrases", true);
            b.startObject("index_prefixes").endObject();
        }));

        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.array("field", "aargle bargle", "foo bar")));
        withLuceneIndex(mapperService, iw -> iw.addDocument(doc.rootDoc()), reader -> {
            TermsEnum phraseTerms = getOnlyLeafReader(reader).terms("field._index_phrase").iterator();
            assertTrue(phraseTerms.seekExact(new BytesRef("foo bar")));
            PostingsEnum phrasePostings = phraseTerms.postings(null, PostingsEnum.POSITIONS);
            assertEquals(0, phrasePostings.nextDoc());
            assertEquals(12, phrasePostings.nextPosition());

            TermsEnum prefixTerms = getOnlyLeafReader(reader).terms("field._index_prefix").iterator();
            assertTrue(prefixTerms.seekExact(new BytesRef("foo")));
            PostingsEnum prefixPostings = prefixTerms.postings(null, PostingsEnum.POSITIONS);
            assertEquals(0, prefixPostings.nextDoc());
            assertEquals(12, prefixPostings.nextPosition());
        });
    }

    public void testSearchAnalyzerSerialization() throws IOException {
        XContentBuilder mapping = fieldMapping(
            b -> b.field("type", "text").field("analyzer", "standard").field("search_analyzer", "keyword")
        );
        assertEquals(Strings.toString(mapping), createDocumentMapper(mapping).mappingSource().toString());

        // special case: default index analyzer
        mapping = fieldMapping(b -> b.field("type", "text").field("analyzer", "default").field("search_analyzer", "keyword"));
        assertEquals(Strings.toString(mapping), createDocumentMapper(mapping).mappingSource().toString());

        // special case: default search analyzer
        mapping = fieldMapping(b -> b.field("type", "text").field("analyzer", "keyword").field("search_analyzer", "default"));
        assertEquals(Strings.toString(mapping), createDocumentMapper(mapping).mappingSource().toString());

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        mappingToXContent(
            createMapperService(fieldMapping(this::minimalMapping)),
            builder,
            new ToXContent.MapParams(Collections.singletonMap("include_defaults", "true"))
        );
        builder.endObject();
        String mappingString = Strings.toString(builder);
        assertTrue(mappingString.contains("analyzer"));
        assertTrue(mappingString.contains("search_analyzer"));
        assertTrue(mappingString.contains("search_quote_analyzer"));
    }

    public void testSearchQuoteAnalyzerSerialization() throws IOException {
        XContentBuilder mapping = fieldMapping(
            b -> b.field("type", "text")
                .field("analyzer", "standard")
                .field("search_analyzer", "standard")
                .field("search_quote_analyzer", "keyword")
        );
        assertEquals(Strings.toString(mapping), createDocumentMapper(mapping).mappingSource().toString());

        // special case: default index/search analyzer
        mapping = fieldMapping(
            b -> b.field("type", "text")
                .field("analyzer", "default")
                .field("search_analyzer", "default")
                .field("search_quote_analyzer", "keyword")
        );
        assertEquals(Strings.toString(mapping), createDocumentMapper(mapping).mappingSource().toString());
    }

    public void testTermVectors() throws IOException {
        XContentBuilder mapping = mapping(
            b -> b.startObject("field1")
                .field("type", "text")
                .field("term_vector", "no")
                .endObject()
                .startObject("field2")
                .field("type", "text")
                .field("term_vector", "yes")
                .endObject()
                .startObject("field3")
                .field("type", "text")
                .field("term_vector", "with_offsets")
                .endObject()
                .startObject("field4")
                .field("type", "text")
                .field("term_vector", "with_positions")
                .endObject()
                .startObject("field5")
                .field("type", "text")
                .field("term_vector", "with_positions_offsets")
                .endObject()
                .startObject("field6")
                .field("type", "text")
                .field("term_vector", "with_positions_offsets_payloads")
                .endObject()
        );

        DocumentMapper defaultMapper = createDocumentMapper(mapping);

        ParsedDocument doc = defaultMapper.parse(
            source(
                b -> b.field("field1", "1234")
                    .field("field2", "1234")
                    .field("field3", "1234")
                    .field("field4", "1234")
                    .field("field5", "1234")
                    .field("field6", "1234")
            )
        );

        assertThat(doc.rootDoc().getField("field1").fieldType().storeTermVectors(), equalTo(false));
        assertThat(doc.rootDoc().getField("field1").fieldType().storeTermVectorOffsets(), equalTo(false));
        assertThat(doc.rootDoc().getField("field1").fieldType().storeTermVectorPositions(), equalTo(false));
        assertThat(doc.rootDoc().getField("field1").fieldType().storeTermVectorPayloads(), equalTo(false));

        assertThat(doc.rootDoc().getField("field2").fieldType().storeTermVectors(), equalTo(true));
        assertThat(doc.rootDoc().getField("field2").fieldType().storeTermVectorOffsets(), equalTo(false));
        assertThat(doc.rootDoc().getField("field2").fieldType().storeTermVectorPositions(), equalTo(false));
        assertThat(doc.rootDoc().getField("field2").fieldType().storeTermVectorPayloads(), equalTo(false));

        assertThat(doc.rootDoc().getField("field3").fieldType().storeTermVectors(), equalTo(true));
        assertThat(doc.rootDoc().getField("field3").fieldType().storeTermVectorOffsets(), equalTo(true));
        assertThat(doc.rootDoc().getField("field3").fieldType().storeTermVectorPositions(), equalTo(false));
        assertThat(doc.rootDoc().getField("field3").fieldType().storeTermVectorPayloads(), equalTo(false));

        assertThat(doc.rootDoc().getField("field4").fieldType().storeTermVectors(), equalTo(true));
        assertThat(doc.rootDoc().getField("field4").fieldType().storeTermVectorOffsets(), equalTo(false));
        assertThat(doc.rootDoc().getField("field4").fieldType().storeTermVectorPositions(), equalTo(true));
        assertThat(doc.rootDoc().getField("field4").fieldType().storeTermVectorPayloads(), equalTo(false));

        assertThat(doc.rootDoc().getField("field5").fieldType().storeTermVectors(), equalTo(true));
        assertThat(doc.rootDoc().getField("field5").fieldType().storeTermVectorOffsets(), equalTo(true));
        assertThat(doc.rootDoc().getField("field5").fieldType().storeTermVectorPositions(), equalTo(true));
        assertThat(doc.rootDoc().getField("field5").fieldType().storeTermVectorPayloads(), equalTo(false));

        assertThat(doc.rootDoc().getField("field6").fieldType().storeTermVectors(), equalTo(true));
        assertThat(doc.rootDoc().getField("field6").fieldType().storeTermVectorOffsets(), equalTo(true));
        assertThat(doc.rootDoc().getField("field6").fieldType().storeTermVectorPositions(), equalTo(true));
        assertThat(doc.rootDoc().getField("field6").fieldType().storeTermVectorPayloads(), equalTo(true));
    }

    public void testEagerGlobalOrdinals() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "text").field("eager_global_ordinals", true)));

        FieldMapper fieldMapper = (FieldMapper) mapper.mappers().getMapper("field");
        assertTrue(fieldMapper.fieldType().eagerGlobalOrdinals());
    }

    public void testFielddata() throws IOException {
        MapperService disabledMapper = createMapperService(fieldMapping(this::minimalMapping));
        assertFalse(disabledMapper.fieldType("field").isAggregatable());
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> disabledMapper.fieldType("field")
                .fielddataBuilder(new FieldDataContext("index", null, null, null, () -> false, MappedFieldType.FielddataOperation.SEARCH))
        );
        assertThat(
            e.getMessage(),
            containsString(
                "Fielddata is disabled on [field] in [index]. "
                    + "Text fields are not optimised for operations that require per-document field data"
            )
        );

        MapperService enabledMapper = createMapperService(fieldMapping(b -> b.field("type", "text").field("fielddata", true)));
        enabledMapper.fieldType("field").fielddataBuilder(FieldDataContext.noRuntimeFields("index", "test")); // no exception
        assertTrue(enabledMapper.fieldType("field").isAggregatable());
        e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(fieldMapping(b -> b.field("type", "text").field("index", false).field("fielddata", true)))
        );
        assertThat(e.getMessage(), containsString("Cannot enable fielddata on a [text] field that is not indexed"));
    }

    public void testFrequencyFilter() throws IOException {
        MapperService mapperService = createMapperService(
            fieldMapping(
                b -> b.field("type", "text")
                    .field("fielddata", true)
                    .startObject("fielddata_frequency_filter")
                    .field("min", 2d)
                    .field("min_segment_size", 1000)
                    .endObject()
            )
        );
        TextFieldType fieldType = (TextFieldType) mapperService.fieldType("field");

        assertThat(fieldType.fielddataMinFrequency(), equalTo(2d));
        assertThat(fieldType.fielddataMaxFrequency(), equalTo((double) Integer.MAX_VALUE));
        assertThat(fieldType.fielddataMinSegmentSize(), equalTo(1000));
    }

    public void testNullConfigValuesFail() throws MapperParsingException {
        Exception e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(fieldMapping(b -> b.field("type", "text").field("analyzer", (String) null)))
        );
        assertThat(e.getMessage(), containsString("[analyzer] on mapper [field] of type [text] must not have a [null] value"));
    }

    public void testNotIndexedFieldPositionIncrement() {
        Exception e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(fieldMapping(b -> b.field("type", "text").field("index", false).field("position_increment_gap", 10)))
        );
        assertThat(e.getMessage(), containsString("Cannot set position_increment_gap on field [field] without positions enabled"));
    }

    public void testAnalyzedFieldPositionIncrementWithoutPositions() {
        for (String indexOptions : Arrays.asList("docs", "freqs")) {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    fieldMapping(b -> b.field("type", "text").field("index_options", indexOptions).field("position_increment_gap", 10))
                )
            );
            assertThat(e.getMessage(), containsString("Cannot set position_increment_gap on field [field] without positions enabled"));
        }
    }

    public void testIndexPrefixIndexTypes() throws IOException {
        {
            DocumentMapper mapper = createDocumentMapper(
                fieldMapping(
                    b -> b.field("type", "text")
                        .field("analyzer", "standard")
                        .startObject("index_prefixes")
                        .endObject()
                        .field("index_options", "offsets")
                )
            );
            ParsedDocument doc = mapper.parse(source(b -> b.field("field", "some text")));
            IndexableField field = doc.rootDoc().getField("field._index_prefix");
            assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS_AND_OFFSETS, field.fieldType().indexOptions());
        }

        {
            DocumentMapper mapper = createDocumentMapper(
                fieldMapping(
                    b -> b.field("type", "text")
                        .field("analyzer", "standard")
                        .startObject("index_prefixes")
                        .endObject()
                        .field("index_options", "freqs")
                )
            );
            ParsedDocument doc = mapper.parse(source(b -> b.field("field", "some text")));
            IndexableField field = doc.rootDoc().getField("field._index_prefix");
            assertEquals(IndexOptions.DOCS, field.fieldType().indexOptions());
            assertFalse(field.fieldType().storeTermVectors());
        }

        {
            DocumentMapper mapper = createDocumentMapper(
                fieldMapping(
                    b -> b.field("type", "text")
                        .field("analyzer", "standard")
                        .startObject("index_prefixes")
                        .endObject()
                        .field("index_options", "positions")
                )
            );
            ParsedDocument doc = mapper.parse(source(b -> b.field("field", "some text")));
            IndexableField field = doc.rootDoc().getField("field._index_prefix");
            assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, field.fieldType().indexOptions());
            assertFalse(field.fieldType().storeTermVectors());
        }

        {
            DocumentMapper mapper = createDocumentMapper(
                fieldMapping(
                    b -> b.field("type", "text")
                        .field("analyzer", "standard")
                        .startObject("index_prefixes")
                        .endObject()
                        .field("term_vector", "with_positions_offsets")
                )
            );
            ParsedDocument doc = mapper.parse(source(b -> b.field("field", "some text")));
            IndexableField field = doc.rootDoc().getField("field._index_prefix");
            assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, field.fieldType().indexOptions());
            assertTrue(field.fieldType().storeTermVectorOffsets());
        }

        {
            DocumentMapper mapper = createDocumentMapper(
                fieldMapping(
                    b -> b.field("type", "text")
                        .field("analyzer", "standard")
                        .startObject("index_prefixes")
                        .endObject()
                        .field("term_vector", "with_positions")
                )
            );
            ParsedDocument doc = mapper.parse(source(b -> b.field("field", "some text")));
            IndexableField field = doc.rootDoc().getField("field._index_prefix");
            assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, field.fieldType().indexOptions());
            assertFalse(field.fieldType().storeTermVectorOffsets());
        }
    }

    public void testNestedIndexPrefixes() throws IOException {
        {
            MapperService mapperService = createMapperService(
                mapping(
                    b -> b.startObject("object")
                        .field("type", "object")
                        .startObject("properties")
                        .startObject("field")
                        .field("type", "text")
                        .startObject("index_prefixes")
                        .endObject()
                        .endObject()
                        .endObject()
                        .endObject()
                )
            );
            MappedFieldType textField = mapperService.fieldType("object.field");
            assertNotNull(textField);
            assertThat(textField, instanceOf(TextFieldType.class));
            MappedFieldType prefix = ((TextFieldType) textField).getPrefixFieldType();
            assertEquals(prefix.name(), "object.field._index_prefix");
            ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("object.field", "some text")));
            IndexableField field = doc.rootDoc().getField("object.field._index_prefix");
            assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, field.fieldType().indexOptions());
            assertFalse(field.fieldType().storeTermVectorOffsets());
        }

        {
            MapperService mapperService = createMapperService(
                mapping(
                    b -> b.startObject("body")
                        .field("type", "text")
                        .startObject("fields")
                        .startObject("with_prefix")
                        .field("type", "text")
                        .startObject("index_prefixes")
                        .endObject()
                        .endObject()
                        .endObject()
                        .endObject()
                )
            );
            MappedFieldType textField = mapperService.fieldType("body.with_prefix");
            assertNotNull(textField);
            assertThat(textField, instanceOf(TextFieldType.class));
            MappedFieldType prefix = ((TextFieldType) textField).getPrefixFieldType();
            assertEquals(prefix.name(), "body.with_prefix._index_prefix");
            ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("body", "some text")));
            IndexableField field = doc.rootDoc().getField("body.with_prefix._index_prefix");

            assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, field.fieldType().indexOptions());
            assertFalse(field.fieldType().storeTermVectorOffsets());
        }
    }

    public void testFastPhraseMapping() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("field").field("type", "text").field("analyzer", "my_stop_analyzer").field("index_phrases", true).endObject();
            // "standard" will be replaced with MockSynonymAnalyzer
            b.startObject("synfield").field("type", "text").field("analyzer", "standard").field("index_phrases", true).endObject();
        }));
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(mapperService);

        Query q = new MatchPhraseQueryBuilder("field", "two words").toQuery(searchExecutionContext);
        assertThat(q, is(new PhraseQuery("field._index_phrase", "two words")));

        Query q2 = new MatchPhraseQueryBuilder("field", "three words here").toQuery(searchExecutionContext);
        assertThat(q2, is(new PhraseQuery("field._index_phrase", "three words", "words here")));

        Query q3 = new MatchPhraseQueryBuilder("field", "two words").slop(1).toQuery(searchExecutionContext);
        assertThat(q3, is(new PhraseQuery(1, "field", "two", "words")));

        Query q4 = new MatchPhraseQueryBuilder("field", "singleton").toQuery(searchExecutionContext);
        assertThat(q4, is(new TermQuery(new Term("field", "singleton"))));

        Query q5 = new MatchPhraseQueryBuilder("field", "sparkle a stopword").toQuery(searchExecutionContext);
        assertThat(q5, is(new PhraseQuery.Builder().add(new Term("field", "sparkle")).add(new Term("field", "stopword"), 2).build()));

        MatchQueryParser matchQueryParser = new MatchQueryParser(searchExecutionContext, QueryVisitor.EMPTY_VISITOR);
        matchQueryParser.setAnalyzer(new MockSynonymAnalyzer());
        Query q6 = matchQueryParser.parse(MatchQueryParser.Type.PHRASE, "synfield", "motor dogs");
        assertThat(
            q6,
            is(
                new MultiPhraseQuery.Builder().add(
                    new Term[] { new Term("synfield._index_phrase", "motor dogs"), new Term("synfield._index_phrase", "motor dog") }
                ).build()
            )
        );

        // https://github.com/elastic/elasticsearch/issues/43976
        CannedTokenStream cts = new CannedTokenStream(new Token("foo", 1, 0, 2, 2), new Token("bar", 0, 0, 2), new Token("baz", 1, 0, 2));
        Analyzer synonymAnalyzer = new Analyzer() {
            @Override
            protected TokenStreamComponents createComponents(String fieldName) {
                return new TokenStreamComponents(reader -> {}, cts);
            }
        };
        matchQueryParser.setAnalyzer(synonymAnalyzer);
        Query q7 = matchQueryParser.parse(MatchQueryParser.Type.BOOLEAN, "synfield", "foo");
        assertThat(
            q7,
            is(
                new BooleanQuery.Builder().add(
                    new BooleanQuery.Builder().add(new TermQuery(new Term("synfield", "foo")), BooleanClause.Occur.SHOULD)
                        .add(
                            new PhraseQuery.Builder().add(new Term("synfield._index_phrase", "bar baz")).build(),
                            BooleanClause.Occur.SHOULD
                        )
                        .build(),
                    BooleanClause.Occur.SHOULD
                ).build()
            )
        );

        ParsedDocument doc = mapperService.documentMapper()
            .parse(source(b -> b.array("field", "Some English text that is going to be very useful", "bad", "Prio 1")));

        List<IndexableField> fields = doc.rootDoc().getFields("field._index_phrase");
        assertEquals(3, fields.size());

        try (TokenStream ts = fields.get(0).tokenStream(mapperService.indexAnalyzer(fields.get(0).name(), f -> null), null)) {
            CharTermAttribute termAtt = ts.addAttribute(CharTermAttribute.class);
            ts.reset();
            assertTrue(ts.incrementToken());
            assertEquals("Some English", termAtt.toString());
        }

        withLuceneIndex(mapperService, iw -> iw.addDocuments(doc.docs()), ir -> {
            IndexSearcher searcher = newSearcher(ir);
            MatchPhraseQueryBuilder queryBuilder = new MatchPhraseQueryBuilder("field", "Prio 1");
            TopDocs td = searcher.search(queryBuilder.toQuery(searchExecutionContext), 1);
            assertEquals(1, td.totalHits.value());
        });

        Exception e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(fieldMapping(b -> b.field("type", "text").field("index", "false").field("index_phrases", true)))
        );
        assertThat(e.getMessage(), containsString("Cannot set index_phrases on unindexed field [field]"));

        e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                fieldMapping(b -> b.field("type", "text").field("index_options", "freqs").field("index_phrases", true))
            )
        );
        assertThat(e.getMessage(), containsString("Cannot set index_phrases on field [field] if positions are not enabled"));
    }

    public void testObjectExistsQuery() throws IOException, ParseException {
        MapperService ms = createMapperService(mapping(b -> {
            b.startObject("foo");
            {
                b.field("type", "object");
                b.startObject("properties");
                {
                    b.startObject("bar");
                    {
                        b.field("type", "text");
                        b.field("index_phrases", true);
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        SearchExecutionContext context = createSearchExecutionContext(ms);
        QueryStringQueryParser parser = new QueryStringQueryParser(context, "f");
        Query q = parser.parse("foo:*");
        assertEquals(new ConstantScoreQuery(new FieldExistsQuery("foo.bar")), q);
    }

    private static void assertAnalyzesTo(Analyzer analyzer, String field, String input, String[] output) throws IOException {
        try (TokenStream ts = analyzer.tokenStream(field, input)) {
            ts.reset();
            CharTermAttribute termAtt = ts.addAttribute(CharTermAttribute.class);
            for (String t : output) {
                assertTrue(ts.incrementToken());
                assertEquals(t, termAtt.toString());
            }
            assertFalse(ts.incrementToken());
            ts.end();
        }
    }

    public void testIndexPrefixMapping() throws IOException {

        {
            MapperService ms = createMapperService(
                fieldMapping(
                    b -> b.field("type", "text")
                        .field("analyzer", "standard")
                        .startObject("index_prefixes")
                        .field("min_chars", 2)
                        .field("max_chars", 6)
                        .endObject()
                )
            );

            ParsedDocument doc = ms.documentMapper()
                .parse(source(b -> b.field("field", "Some English text that is going to be very useful")));
            List<IndexableField> fields = doc.rootDoc().getFields("field._index_prefix");
            assertEquals(1, fields.size());
            withLuceneIndex(ms, iw -> iw.addDocument(doc.rootDoc()), ir -> {}); // check we can index

            assertAnalyzesTo(
                ms.indexAnalyzer("field._index_prefix", f -> null),
                "field._index_prefix",
                "tweedledum",
                new String[] { "tw", "twe", "twee", "tweed", "tweedl" }
            );
        }

        {
            MapperService ms = createMapperService(
                fieldMapping(b -> b.field("type", "text").field("analyzer", "standard").startObject("index_prefixes").endObject())
            );
            assertAnalyzesTo(
                ms.indexAnalyzer("field._index_prefix", f -> null),
                "field._index_prefix",
                "tweedledum",
                new String[] { "tw", "twe", "twee", "tweed" }
            );
        }

        {
            MapperService ms = createMapperService(fieldMapping(b -> b.field("type", "text").nullField("index_prefixes")));
            expectThrows(
                Exception.class,
                () -> ms.indexAnalyzer("field._index_prefixes", f -> null).tokenStream("field._index_prefixes", "test")
            );
        }

        {
            MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
                b.field("type", "text").field("analyzer", "standard");
                b.startObject("index_prefixes").field("min_chars", 1).field("max_chars", 10).endObject();
                b.startObject("fields").startObject("_index_prefix").field("type", "text").endObject().endObject();
            })));
            assertThat(e.getMessage(), containsString("Cannot use reserved field name [field._index_prefix]"));
        }

        {
            MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
                b.field("type", "text").field("analyzer", "standard");
                b.startObject("index_prefixes").field("min_chars", 11).field("max_chars", 10).endObject();
            })));
            assertThat(e.getMessage(), containsString("min_chars [11] must be less than max_chars [10]"));
        }

        {
            MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
                b.field("type", "text").field("analyzer", "standard");
                b.startObject("index_prefixes").field("min_chars", 0).field("max_chars", 10).endObject();
            })));
            assertThat(e.getMessage(), containsString("min_chars [0] must be greater than zero"));
        }

        {
            MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
                b.field("type", "text").field("analyzer", "standard");
                b.startObject("index_prefixes").field("min_chars", 1).field("max_chars", 25).endObject();
            })));
            assertThat(e.getMessage(), containsString("max_chars [25] must be less than 20"));
        }

        {
            MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
                b.field("type", "text").field("analyzer", "standard").field("index", false);
                b.startObject("index_prefixes").endObject();
            })));
            assertThat(e.getMessage(), containsString("Cannot set index_prefixes on unindexed field [field]"));
        }
    }

    /**
     * An intervals prefix shorter than min_chars must find tokens of every length, including those shorter than
     * min_chars, must not expand to every token on the parent field, and must match the prefix literally.
     */
    public void testPrefixIntervalsWithIndexPrefixes() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "text");
            b.field("analyzer", "keyword");
            b.startObject("index_prefixes").field("min_chars", 3).field("max_chars", 3).endObject();
        }));
        // more tokens starting with "abc" than a single prefix may expand to
        int numAbc = IndexSearcher.getMaxClauseCount() + 1;
        withLuceneIndex(mapperService, iw -> {
            for (int i = 0; i < numAbc; i++) {
                String value = "abc" + i;
                iw.addDocument(mapperService.documentMapper().parse(source(b -> b.field("field", value))).rootDoc());
            }
            iw.addDocument(mapperService.documentMapper().parse(source(b -> b.field("field", "ab"))).rootDoc());
            for (String value : List.of("a?c", "a*c", "a\\c")) {
                iw.addDocument(mapperService.documentMapper().parse(source(b -> b.field("field", value))).rootDoc());
            }
            iw.forceMerge(1);
        }, reader -> {
            IndexSearcher searcher = newSearcher(reader);
            SearchExecutionContext context = createSearchExecutionContext(mapperService, searcher);
            assertEquals(
                numAbc + 4,
                searcher.count(new IntervalQueryBuilder("field", new IntervalsSourceProvider.Prefix("a", null, null)).toQuery(context))
            );
            // literal ?, * and \ are not wildcard syntax
            for (String prefix : List.of("a?", "a*", "a\\")) {
                assertEquals(
                    prefix,
                    1,
                    searcher.count(
                        new IntervalQueryBuilder("field", new IntervalsSourceProvider.Prefix(prefix, null, null)).toQuery(context)
                    )
                );
            }
        });
    }

    public void testFastPhrasePrefixes() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "text");
                b.field("analyzer", "my_stop_analyzer");
                b.startObject("index_prefixes").field("min_chars", 2).field("max_chars", 10).endObject();
            }
            b.endObject();
            b.startObject("synfield");
            {
                b.field("type", "text");
                b.field("analyzer", "standard"); // "standard" will be replaced with MockSynonymAnalyzer
                b.field("index_phrases", true);
                b.startObject("index_prefixes").field("min_chars", 2).field("max_chars", 10).endObject();
            }
            b.endObject();
        }));

        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("synfield", "some text which we will index")));
        withLuceneIndex(mapperService, iw -> iw.addDocument(doc.rootDoc()), ir -> {}); // check indexing

        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(mapperService);

        {
            Query q = new MatchPhrasePrefixQueryBuilder("field", "two words").toQuery(searchExecutionContext);
            Query expected = new SpanNearQuery.Builder("field", true).addClause(new SpanTermQuery(new Term("field", "two")))
                .addClause(new FieldMaskingSpanQuery(new SpanTermQuery(new Term("field._index_prefix", "words")), "field"))
                .build();
            assertThat(q, equalTo(expected));
        }

        {
            Query q = new MatchPhrasePrefixQueryBuilder("field", "three words here").toQuery(searchExecutionContext);
            Query expected = new SpanNearQuery.Builder("field", true).addClause(new SpanTermQuery(new Term("field", "three")))
                .addClause(new SpanTermQuery(new Term("field", "words")))
                .addClause(new FieldMaskingSpanQuery(new SpanTermQuery(new Term("field._index_prefix", "here")), "field"))
                .build();
            assertThat(q, equalTo(expected));
        }

        {
            Query q = new MatchPhrasePrefixQueryBuilder("field", "two words").slop(1).toQuery(searchExecutionContext);
            MultiPhrasePrefixQuery mpq = new MultiPhrasePrefixQuery("field");
            mpq.setSlop(1);
            mpq.add(new Term("field", "two"));
            mpq.add(new Term("field", "words"));
            assertThat(q, equalTo(mpq));
        }

        {
            Query q = new MatchPhrasePrefixQueryBuilder("field", "singleton").toQuery(searchExecutionContext);
            assertThat(
                q,
                is(new SynonymQuery.Builder("field._index_prefix").addTerm(new Term("field._index_prefix", "singleton")).build())
            );
        }

        {

            Query q = new MatchPhrasePrefixQueryBuilder("field", "sparkle a stopword").toQuery(searchExecutionContext);
            Query expected = new SpanNearQuery.Builder("field", true).addClause(new SpanTermQuery(new Term("field", "sparkle")))
                .addGap(1)
                .addClause(new FieldMaskingSpanQuery(new SpanTermQuery(new Term("field._index_prefix", "stopword")), "field"))
                .build();
            assertThat(q, equalTo(expected));
        }

        {
            MatchQueryParser matchQueryParser = new MatchQueryParser(searchExecutionContext, QueryVisitor.EMPTY_VISITOR);
            matchQueryParser.setAnalyzer(new MockSynonymAnalyzer());
            Query q = matchQueryParser.parse(MatchQueryParser.Type.PHRASE_PREFIX, "synfield", "motor dogs");
            Query expected = new SpanNearQuery.Builder("synfield", true).addClause(new SpanTermQuery(new Term("synfield", "motor")))
                .addClause(
                    new SpanOrQuery(
                        new FieldMaskingSpanQuery(new SpanTermQuery(new Term("synfield._index_prefix", "dogs")), "synfield"),
                        new FieldMaskingSpanQuery(new SpanTermQuery(new Term("synfield._index_prefix", "dog")), "synfield")
                    )
                )
                .build();
            assertThat(q, equalTo(expected));
        }

        {
            MatchQueryParser matchQueryParser = new MatchQueryParser(searchExecutionContext, QueryVisitor.EMPTY_VISITOR);
            matchQueryParser.setPhraseSlop(1);
            matchQueryParser.setAnalyzer(new MockSynonymAnalyzer());
            Query q = matchQueryParser.parse(MatchQueryParser.Type.PHRASE_PREFIX, "synfield", "two dogs");
            MultiPhrasePrefixQuery mpq = new MultiPhrasePrefixQuery("synfield");
            mpq.setSlop(1);
            mpq.add(new Term("synfield", "two"));
            mpq.add(new Term[] { new Term("synfield", "dogs"), new Term("synfield", "dog") });
            assertThat(q, equalTo(mpq));
        }

        {
            Query q = new MatchPhrasePrefixQueryBuilder("field", "motor d").toQuery(searchExecutionContext);
            MultiPhrasePrefixQuery mpq = new MultiPhrasePrefixQuery("field");
            mpq.add(new Term("field", "motor"));
            mpq.add(new Term("field", "d"));
            assertThat(q, equalTo(mpq));
        }
    }

    public void testSimpleMerge() throws IOException {
        XContentBuilder startingMapping = fieldMapping(
            b -> b.field("type", "text").startObject("index_prefixes").endObject().field("index_phrases", true)
        );
        MapperService mapperService = createMapperService(startingMapping);
        assertThat(mapperService.documentMapper().mappers().getMapper("field"), instanceOf(TextFieldMapper.class));

        merge(mapperService, startingMapping);
        assertThat(mapperService.documentMapper().mappers().getMapper("field"), instanceOf(TextFieldMapper.class));

        XContentBuilder differentPrefix = fieldMapping(
            b -> b.field("type", "text").startObject("index_prefixes").field("min_chars", "3").endObject().field("index_phrases", true)
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> merge(mapperService, differentPrefix));
        assertThat(e.getMessage(), containsString("Cannot update parameter [index_prefixes]"));

        XContentBuilder differentPhrases = fieldMapping(
            b -> b.field("type", "text").startObject("index_prefixes").endObject().field("index_phrases", false)
        );
        e = expectThrows(IllegalArgumentException.class, () -> merge(mapperService, differentPhrases));
        assertThat(e.getMessage(), containsString("Cannot update parameter [index_phrases]"));

        XContentBuilder newField = mapping(b -> {
            b.startObject("field").field("type", "text").startObject("index_prefixes").endObject().field("index_phrases", true).endObject();
            b.startObject("other_field").field("type", "keyword").endObject();
        });
        merge(mapperService, newField);
        assertThat(mapperService.documentMapper().mappers().getMapper("field"), instanceOf(TextFieldMapper.class));
        assertThat(mapperService.documentMapper().mappers().getMapper("other_field"), instanceOf(KeywordFieldMapper.class));
    }

    @Override
    protected Object generateRandomInputValue(MappedFieldType ft) {
        assumeFalse("We don't have a way to assert things here", true);
        return null;
    }

    @Override
    protected void randomFetchTestFieldConfig(XContentBuilder b) throws IOException {
        assumeFalse("We don't have a way to assert things here", true);
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return false;
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        assumeFalse("ignore_malformed not supported", ignoreMalformed);
        return TextFieldFamilySyntheticSourceTestSetup.syntheticSourceSupport("text", true, false, true, false);
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupportColumnar(boolean ignoreMalformed) {
        assumeFalse("ignore_malformed not supported", ignoreMalformed);
        return TextFieldFamilySyntheticSourceTestSetup.syntheticSourceSupport("text", true, false, true, true);
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        throw new AssumptionViolatedException("not supported");
    }

    @Override
    protected void validateRoundTripReader(String syntheticSource, DirectoryReader reader, DirectoryReader roundTripReader) {
        TextFieldFamilySyntheticSourceTestSetup.validateRoundTripReader(syntheticSource, reader, roundTripReader);
    }

    public void testUnknownAnalyzerOnLegacyIndex() throws IOException {
        XContentBuilder startingMapping = fieldMapping(b -> b.field("type", "text").field("analyzer", "does_not_exist"));

        expectThrows(MapperParsingException.class, () -> createMapperService(startingMapping));

        MapperService mapperService = createMapperService(IndexVersion.fromId(5000099), startingMapping);
        assertThat(mapperService.documentMapper().mappers().getMapper("field"), instanceOf(TextFieldMapper.class));

        merge(mapperService, startingMapping);
        assertThat(mapperService.documentMapper().mappers().getMapper("field"), instanceOf(TextFieldMapper.class));

        // check that analyzer can be swapped out on legacy index
        XContentBuilder differentAnalyzer = fieldMapping(b -> b.field("type", "text").field("analyzer", "keyword"));
        merge(mapperService, differentAnalyzer);
        assertThat(mapperService.documentMapper().mappers().getMapper("field"), instanceOf(TextFieldMapper.class));
    }

    public void testIgnoreFieldDataOnLegacyIndex() throws IOException {
        XContentBuilder mapping = fieldMapping(b -> b.field("type", "text").field("fielddata", true));
        MapperService mapperService = createMapperService(mapping);
        assertTrue(((TextFieldMapper) mapperService.documentMapper().mappers().getMapper("field")).fieldType().fielddata());

        mapperService = createMapperService(IndexVersion.fromId(5000099), mapping);
        assertFalse(((TextFieldMapper) mapperService.documentMapper().mappers().getMapper("field")).fieldType().fielddata());

        MapperService finalMapperService = mapperService;
        expectThrows(
            IllegalArgumentException.class,
            () -> ((TextFieldMapper) finalMapperService.documentMapper().mappers().getMapper("field")).fieldType()
                .fielddataBuilder(FieldDataContext.noRuntimeFields("index", "test"))
        );
    }

    public void testIgnoreEagerGlobalOrdinalsOnLegacyIndex() throws IOException {
        XContentBuilder mapping = fieldMapping(b -> b.field("type", "text").field("eager_global_ordinals", true));
        MapperService mapperService = createMapperService(mapping);
        assertTrue(((TextFieldMapper) mapperService.documentMapper().mappers().getMapper("field")).fieldType().eagerGlobalOrdinals());

        mapperService = createMapperService(IndexVersion.fromId(5000099), mapping);
        assertFalse(((TextFieldMapper) mapperService.documentMapper().mappers().getMapper("field")).fieldType().eagerGlobalOrdinals());
    }

    public void testDocValues() throws IOException {
        MapperService mapper = createMapperService(fieldMapping(b -> b.field("type", "text")));
        for (String input : new String[] {
            "foo",       // Won't be tokenized
            "foo bar",   // Will be tokenized. But script doc values still returns the whole field.
        }) {
            assertScriptDocValues(mapper, input, equalTo(List.of(input)));
        }
    }

    public void testDocValuesLoadedFromStoredSynthetic() throws IOException {
        MapperService mapper = createSytheticSourceMapperService(fieldMapping(b -> b.field("type", "text").field("store", true)));
        for (String input : new String[] {
            "foo",       // Won't be tokenized
            "foo bar",   // Will be tokenized. But script doc values still returns the whole field.
        }) {
            assertScriptDocValues(mapper, input, equalTo(List.of(input)));
        }
    }

    public void testDocValuesLoadedFromSubKeywordSynthetic() throws IOException {
        MapperService mapper = createSytheticSourceMapperService(fieldMapping(b -> {
            b.field("type", "text");
            b.startObject("fields");
            {
                b.startObject("raw").field("type", "keyword").endObject();
            }
            b.endObject();
        }));
        for (String input : new String[] {
            "foo",       // Won't be tokenized
            "foo bar",   // Will be tokenized. But script doc values still returns the whole field.
        }) {
            assertScriptDocValues(mapper, input, equalTo(List.of(input)));
        }
    }

    public void testDocValuesLoadedFromSubStoredKeywordSynthetic() throws IOException {
        MapperService mapper = createSytheticSourceMapperService(fieldMapping(b -> {
            b.field("type", "text");
            b.startObject("fields");
            {
                b.startObject("raw").field("type", "keyword").field("doc_values", false).field("store", true).endObject();
            }
            b.endObject();
        }));
        for (String input : new String[] {
            "foo",       // Won't be tokenized
            "foo bar",   // Will be tokenized. But script doc values still returns the whole field.
        }) {
            assertScriptDocValues(mapper, input, equalTo(List.of(input)));
        }
    }

    public void testEmpty() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "text")));
        var d0 = source(b -> b.field("field", new String[0]));
        var d1 = source(b -> b.field("field", ""));
        var d2 = source(b -> b.field("field", "hello"));
        var d3 = source(b -> b.nullField("field"));
        withLuceneIndex(mapperService, iw -> {
            for (SourceToParse src : List.of(d0, d1, d2, d3)) {
                iw.addDocument(mapperService.documentMapper().parse(src).rootDoc());
            }
        }, reader -> {
            IndexSearcher searcher = newSearcher(reader);
            MappedFieldType ft = mapperService.fieldType("field");
            SourceProvider sourceProvider = mapperService.mappingLookup().isSourceSynthetic() ? (ctx, doc) -> {
                throw new IllegalArgumentException("Can't load source in scripts in synthetic mode");
            } : SourceProvider.fromLookup(mapperService.mappingLookup(), null, mapperService.getMapperMetrics().sourceFieldMetrics(), null);
            SearchLookup searchLookup = new SearchLookup(null, null, sourceProvider);
            var indexSettings = mapperService.getIndexSettings();
            IndexFieldData<?> sfd = ft.fielddataBuilder(
                new FieldDataContext("", indexSettings, () -> searchLookup, Set::of, () -> false, MappedFieldType.FielddataOperation.SCRIPT)
            ).build(null, null);
            LeafFieldData lfd = sfd.load(getOnlyLeafReader(searcher.getIndexReader()).getContext());
            TextDocValuesField scriptDV = (TextDocValuesField) lfd.getScriptFieldFactory("field");
            SortableBinaryDocValues dv = scriptDV.getInput();
            assertFalse(dv.advanceExact(0));
            assertTrue(dv.advanceExact(1));
            assertTrue(dv.advanceExact(2));
            assertFalse(dv.advanceExact(3));
        });
    }

    public void testNormsEnabledByDefault() throws IOException {
        // given
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), IndexMode.STANDARD.getName());
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> {
            b.startObject("potato");
            b.field("type", "text");
            b.endObject();
        });

        var source = source(b -> b.field("potato", "a potato flew around my room"));

        // when
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("potato");
        IndexableFieldType fieldType = fields.get(0).fieldType();

        // then
        assertThat(fieldType.omitNorms(), is(false));
    }

    public void testNormsEnabledWhenIndexModeIsNotGiven() throws IOException {
        // given
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> {
            b.startObject("potato");
            b.field("type", "text");
            b.endObject();
        });

        var source = source(b -> b.field("potato", "a potato flew around my room"));

        // when
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("potato");
        IndexableFieldType fieldType = fields.get(0).fieldType();

        // then
        assertThat(fieldType.omitNorms(), is(false));
    }

    public void textNormsEnabledWhenIndexModeIsNull() throws IOException {
        // given
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), (String) null);
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> {
            b.startObject("potato");
            b.field("type", "text");
            b.endObject();
        });

        var source = source(b -> b.field("potato", "a potato flew around my room"));

        // when
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("potato");
        IndexableFieldType fieldType = fields.get(0).fieldType();

        // then
        assertThat(fieldType.omitNorms(), is(false));
    }

    public void testNormsDisabledWhenIndexModeIsLogsDb() throws IOException {
        // given
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.getName());
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> {
            b.startObject("potato");
            b.field("type", "text");
            b.endObject();
        });

        var source = source(b -> {
            b.field("@timestamp", Instant.now());
            b.field("potato", "a potato flew around my room");
        });

        // when
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("potato");
        IndexableFieldType fieldType = fields.get(0).fieldType();

        // then
        assertThat(fieldType.omitNorms(), is(true));
    }

    public void testNormsDisabledWhenIndexModeIsTsdb() throws IOException {
        // given
        Instant currentTime = Instant.now();
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), currentTime.minus(1, ChronoUnit.HOURS).toEpochMilli())
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), currentTime.plus(1, ChronoUnit.HOURS).toEpochMilli())
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dimension")
            .put(IndexSettings.SYNTHETIC_ID.getKey(), randomBoolean());
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> {
            b.startObject("potato");
            b.field("type", "text");
            b.endObject();

            b.startObject("@timestamp");
            b.field("type", "date");
            b.endObject();
        });

        var source = source(null, b -> {
            b.field("@timestamp", Instant.now());
            b.field("potato", "a potato flew around my room");
        }, TimeSeriesRoutingHashFieldMapper.DUMMY_ENCODED_VALUE);

        // when
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("potato");
        IndexableFieldType fieldType = fields.get(0).fieldType();

        // then
        assertThat(fieldType.omitNorms(), is(true));
    }

    public void testNormsEnabledWhenIndexModeIsLogsDb_bwcCheck() throws IOException {
        // given
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.getName());
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> {
            b.startObject("potato");
            b.field("type", "text");
            b.endObject();
        });

        var source = source(b -> {
            b.field("@timestamp", Instant.now());
            b.field("potato", "a potato flew around my room");
        });

        // when
        IndexVersion bwcIndexVersion = IndexVersions.EXCLUDE_SOURCE_VECTORS_DEFAULT;
        DocumentMapper mapper = createMapperService(bwcIndexVersion, indexSettings, mapping).documentMapper();
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("potato");
        IndexableFieldType fieldType = fields.get(0).fieldType();

        // then
        assertThat(fieldType.omitNorms(), is(false));
    }

    public void testNormsEnabledWhenIndexModeIsTsdb_bwcCheck() throws IOException {
        // given
        Instant currentTime = Instant.now();
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), currentTime.minus(1, ChronoUnit.HOURS).toEpochMilli())
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), currentTime.plus(1, ChronoUnit.HOURS).toEpochMilli())
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dimension");
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> {
            b.startObject("potato");
            b.field("type", "text");
            b.endObject();

            b.startObject("@timestamp");
            b.field("type", "date");
            b.endObject();
        });

        var source = source(TimeSeriesRoutingHashFieldMapper.DUMMY_ENCODED_VALUE, b -> {
            b.field("@timestamp", Instant.now());
            b.field("potato", "a potato flew around my room");
        }, null);

        // when
        IndexVersion bwcIndexVersion = IndexVersions.EXCLUDE_SOURCE_VECTORS_DEFAULT;
        DocumentMapper mapper = createMapperService(bwcIndexVersion, indexSettings, mapping).documentMapper();
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("potato");
        IndexableFieldType fieldType = fields.get(0).fieldType();

        // then
        assertThat(fieldType.omitNorms(), is(false));
    }

    public void testNormsDisabledWhenIndexModeIsColumnar() throws IOException {
        // given
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName());
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> {
            b.startObject("potato");
            b.field("type", "text");
            b.endObject();
        });

        var source = source(b -> {
            b.field("@timestamp", Instant.now());
            b.field("potato", "a potato flew around my room");
        });

        // when
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("potato");
        IndexableFieldType fieldType = fields.get(0).fieldType();

        // then
        assertThat(fieldType.omitNorms(), is(true));
    }

    public void testNormsDisabledWhenIndexModeIsColumnarLogsdb() throws IOException {
        // given
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB_COLUMNAR.getName());
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> {
            b.startObject("potato");
            b.field("type", "text");
            b.endObject();
        });

        var source = source(b -> {
            b.field("@timestamp", Instant.now());
            b.field("potato", "a potato flew around my room");
        });

        // when
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();
        ParsedDocument doc = mapper.parse(source);

        List<IndexableField> fields = doc.rootDoc().getFields("potato");
        IndexableFieldType fieldType = fields.get(0).fieldType();

        // then
        assertThat(fieldType.omitNorms(), is(true));
    }

    public void testNormsEnabledWhenIndexModeIsVectordbColumnar() throws IOException {
        Settings indexSettings = getIndexSettingsBuilder().put(IndexSettings.MODE.getKey(), IndexMode.VECTORDB_COLUMNAR.getName()).build();
        XContentBuilder mapping = mapping(b -> b.startObject("potato").field("type", "text").endObject());
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();
        ParsedDocument doc = mapper.parse(source(b -> b.field("potato", "a potato flew around my room")));

        assertTrue(
            doc.rootDoc()
                .getFields("potato")
                .stream()
                .anyMatch(
                    field -> field.fieldType().indexOptions() == IndexOptions.DOCS_AND_FREQS_AND_POSITIONS
                        && field.fieldType().omitNorms() == false
                )
        );
        assertTrue(doc.rootDoc().getFields("potato").stream().anyMatch(field -> field.fieldType().docValuesType() != DocValuesType.NONE));
    }

    public void testDocValuesEnabledByDefaultWhenIndexModeIsColumnar() throws IOException {
        assertDocValuesEnabledByDefaultInColumnarMode(IndexMode.COLUMNAR);
    }

    public void testDocValuesEnabledByDefaultWhenIndexModeIsColumnarLogsdb() throws IOException {
        assertDocValuesEnabledByDefaultInColumnarMode(IndexMode.LOGSDB_COLUMNAR);
    }

    public void testDocValuesEnabledByDefaultWhenIndexModeIsVectordbColumnar() throws IOException {
        assertDocValuesEnabledByDefaultInColumnarMode(IndexMode.VECTORDB_COLUMNAR);
    }

    private void assertDocValuesEnabledByDefaultInColumnarMode(IndexMode indexMode) throws IOException {
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), indexMode.getName());
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> b.startObject("field").field("type", "text").endObject());

        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();
        TextFieldMapper textMapper = (TextFieldMapper) mapper.mappers().getMapper("field");

        // Strictly columnar indices read field values from doc values, so doc values are on by default even without an explicit doc_values.
        assertTrue(textMapper.fieldType().hasDocValues());

        var source = source(b -> {
            b.field("@timestamp", Instant.now());
            b.field("field", randomAlphanumericOfLength(10));
        });
        ParsedDocument doc = mapper.parse(source);
        boolean hasDocValuesField = false;
        for (IndexableField field : doc.rootDoc().getFields("field")) {
            if (field.fieldType().docValuesType() == DocValuesType.BINARY) {
                hasDocValuesField = true;
            }
        }
        assertTrue("Should have a doc_values field in columnar mode by default", hasDocValuesField);
    }

    public void testDefaultIndexOptionsIsDocsWhenIndexModeIsColumnar() throws IOException {
        assertDefaultIndexOptionsIsDocsInColumnarMode(IndexMode.COLUMNAR);
    }

    public void testDefaultIndexOptionsIsDocsWhenIndexModeIsColumnarLogsdb() throws IOException {
        assertDefaultIndexOptionsIsDocsInColumnarMode(IndexMode.LOGSDB_COLUMNAR);
    }

    public void testDefaultIndexOptionsIsPositionsWhenIndexModeIsVectordbColumnar() throws IOException {
        // vectordb_columnar is search-optimized, so it keeps the "positions" default rather than dropping to "docs".
        Settings indexSettings = getIndexSettingsBuilder().put(IndexSettings.MODE.getKey(), IndexMode.VECTORDB_COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(indexSettings, mapping(b -> b.startObject("field").field("type", "text").endObject()))
            .documentMapper();
        ParsedDocument doc = mapper.parse(source(b -> {
            b.field("@timestamp", Instant.now());
            b.field("field", "a quick brown fox");
        }));
        assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, indexedFieldIndexOptions(doc, "field"));
    }

    private void assertDefaultIndexOptionsIsDocsInColumnarMode(IndexMode indexMode) throws IOException {
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), indexMode.getName());
        Settings indexSettings = indexSettingsBuilder.build();

        // Strictly columnar indices read values from doc values and default norms off, so an omitted index_options defaults to
        // "docs" rather than "positions".
        DocumentMapper mapper = createMapperService(indexSettings, mapping(b -> b.startObject("field").field("type", "text").endObject()))
            .documentMapper();
        ParsedDocument doc = mapper.parse(source(b -> {
            b.field("@timestamp", Instant.now());
            b.field("field", "a quick brown fox");
        }));
        assertEquals(IndexOptions.DOCS, indexedFieldIndexOptions(doc, "field"));

        // An explicit index_options still overrides the columnar default.
        DocumentMapper explicitMapper = createMapperService(
            indexSettings,
            mapping(b -> b.startObject("field").field("type", "text").field("index_options", "positions").endObject())
        ).documentMapper();
        ParsedDocument explicitDoc = explicitMapper.parse(source(b -> {
            b.field("@timestamp", Instant.now());
            b.field("field", "a quick brown fox");
        }));
        assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, indexedFieldIndexOptions(explicitDoc, "field"));

        // index_phrases needs positions; when it is set without an explicit index_options the columnar default stays "positions".
        DocumentMapper phrasesMapper = createMapperService(
            indexSettings,
            mapping(b -> b.startObject("field").field("type", "text").field("index_phrases", true).endObject())
        ).documentMapper();
        ParsedDocument phrasesDoc = phrasesMapper.parse(source(b -> {
            b.field("@timestamp", Instant.now());
            b.field("field", "a quick brown fox");
        }));
        assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, indexedFieldIndexOptions(phrasesDoc, "field"));
    }

    public void testDefaultIndexOptionsBeforeVersionKeepsPositionsInColumnarMode() throws IOException {
        // Indices created before TEXT_INDEX_OPTIONS_DOCS_BY_DEFAULT_IN_COLUMNAR keep the historical "positions" default so their
        // existing segments (which may already carry positions) stay consistent on upgrade.
        IndexVersion oldVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.TEXT_INDEX_OPTIONS_DOCS_BY_DEFAULT_IN_COLUMNAR);
        Settings indexSettings = getIndexSettingsBuilder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(
            oldVersion,
            indexSettings,
            mapping(b -> b.startObject("field").field("type", "text").endObject())
        ).documentMapper();
        ParsedDocument doc = mapper.parse(source(b -> {
            b.field("@timestamp", Instant.now());
            b.field("field", "a quick brown fox");
        }));
        assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, indexedFieldIndexOptions(doc, "field"));
    }

    public void testDefaultIndexOptionsIsPositionsInStandardMode() throws IOException {
        // Standard (non-columnar) indices keep the historical "positions" default when index_options is omitted.
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "text")));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "a quick brown fox")));
        assertEquals(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, indexedFieldIndexOptions(doc, "field"));
    }

    private static IndexOptions indexedFieldIndexOptions(ParsedDocument doc, String field) {
        for (IndexableField indexableField : doc.rootDoc().getFields(field)) {
            if (indexableField.fieldType().indexOptions() != IndexOptions.NONE) {
                return indexableField.fieldType().indexOptions();
            }
        }
        throw new AssertionError("no indexed field found for [" + field + "]");
    }

    public void testTextKeepsOwnDocValuesInColumnarMode() throws IOException {

        // In columnar mode a text field always keeps its own doc values and reconstructs _source from them, regardless
        // of any keyword multi-field. A keyword multi-field is never used as a doc-values delegate, so its own config
        // (plain, null_value, ignore_above, or doc_values:false for a search-only analyzer copy) does not matter.
        assertTextKeepsOwnDocValues(b -> {});
        assertTextKeepsOwnDocValues(b -> b.field("null_value", "NULL"));
        assertTextKeepsOwnDocValues(b -> b.field("ignore_above", 10));
        assertTextKeepsOwnDocValues(b -> b.field("doc_values", false));
        assertWarnings(
            "The [doc_values] parameter of field [keyword] is ignored in columnar index modes, because doc values are always enabled. "
                + "Remove the parameter."
        );
    }

    private void assertTextKeepsOwnDocValues(CheckedConsumer<XContentBuilder, IOException> keywordConfig) throws IOException {
        Settings.Builder indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName());
        Settings indexSettings = indexSettingsBuilder.build();

        XContentBuilder mapping = mapping(b -> {
            b.startObject("field");
            b.field("type", "text");
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            keywordConfig.accept(b);
            b.endObject();
            b.endObject();
            b.endObject();
        });

        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();
        TextFieldMapper textMapper = (TextFieldMapper) mapper.mappers().getMapper("field");
        assertTrue("text field keeps its own doc values in columnar mode", textMapper.fieldType().hasDocValues());

        var source = source(b -> {
            b.field("@timestamp", Instant.now());
            b.array("field", randomAlphanumericOfLength(8), randomAlphanumericOfLength(8));
        });
        ParsedDocument doc = mapper.parse(source);

        boolean hasOwnBinaryDocValues = false;
        boolean hasOwnOffsets = false;
        for (IndexableField field : doc.rootDoc().getFields()) {
            if (field.name().equals("field") && field.fieldType().docValuesType() == DocValuesType.BINARY) {
                hasOwnBinaryDocValues = true;
            }
            if (field.name().equals("field.offsets")) {
                hasOwnOffsets = true;
            }
        }
        assertTrue("text field's own binary doc values", hasOwnBinaryDocValues);
        // High-cardinality columnar fields store values in document order in their own binary doc values, never via a sidecar offsets
        // field.
        assertFalse("text field's own offsets sidecar", hasOwnOffsets);
        assertTrue("text field stores array values in order", textMapper.storesArrayValuesInOrder());
    }

    public void testConditionalBlockLoader() throws IOException {
        int numDocs = between(5, 100);
        List<Object> textValues = new ArrayList<>();
        for (int i = 0; i < numDocs; i++) {
            int numValues = between(1, 2);
            if (numValues == 1) {
                textValues.add(randomAlphaOfLength(between(1, 512)));
            } else {
                Set<String> subs = new HashSet<>();
                for (int v = 0; v < numValues; v++) {
                    subs.add(randomAlphaOfLength(between(1, 512)));
                }
                textValues.add(subs);
            }
        }
        for (int ignoreAbove : List.of(5, 20, 128, 256, 512, 1000, Integer.MAX_VALUE)) {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            final int ignoreAboveFinal = ignoreAbove;
            var mapping = mapping(b -> {
                b.startObject("name");
                b.field("type", "text");
                b.startObject("fields");
                b.startObject("keyword");
                b.field("type", "keyword");
                b.field("ignore_above", ignoreAboveFinal);
                b.endObject();
                b.endObject();
                b.endObject();
            });
            try (MapperService mapperService = createSytheticSourceMapperService(mapping); Directory directory = newDirectory()) {
                IndexWriterConfig conf = new IndexWriterConfig();
                conf.setMergePolicy(NoMergePolicy.INSTANCE);
                IndexWriter iw = new IndexWriter(directory, conf);
                DocumentMapper mapper = mapperService.documentMapper();
                for (Object v : textValues) {
                    var source = source(b -> { b.field("name", v); });
                    ParsedDocument doc = mapper.parse(source);
                    iw.addDocument(doc.rootDoc());
                }
                iw.close();
                try (DirectoryReader reader = DirectoryReader.open(directory)) {
                    LeafReaderContext ctx = reader.leaves().get(0);
                    BlockLoader blockLoader = mapperService.fieldType("name")
                        .blockLoader(new DummyBlockLoaderContext.MapperServiceBlockLoaderContext(mapperService) {});
                    Predicate<Object> exceedIgnoreAbove = v -> {
                        if (v instanceof Collection<?> ls) {
                            return ls.stream().anyMatch(s -> s.toString().length() > ignoreAbove);
                        } else {
                            return v.toString().length() > ignoreAbove;
                        }
                    };
                    final TestBlock testBlock;
                    if (textValues.stream().anyMatch(exceedIgnoreAbove)) {
                        assertNull(blockLoader.columnAtATimeReader(ctx));
                        assertFalse(blockLoader.rowStrideStoredFieldSpec().noRequirements());
                        try (var rowReader = blockLoader.rowStrideReader(breaker, ctx)) {
                            StoredFieldsSpec storedFieldsSpec = blockLoader.rowStrideStoredFieldSpec();
                            SourceLoader.Leaf leafSourceLoader = null;
                            if (storedFieldsSpec.requiresSource()) {
                                var sourceLoader = mapperService.mappingLookup().newSourceLoader(null, SourceFieldMetrics.NOOP, null);
                                leafSourceLoader = sourceLoader.leaf(ctx, null);
                                storedFieldsSpec = storedFieldsSpec.merge(
                                    new StoredFieldsSpec(true, storedFieldsSpec.requiresMetadata(), sourceLoader.requiredStoredFields())
                                );
                            }
                            var storedFields = new BlockLoaderStoredFieldsFromLeafLoader(
                                StoredFieldLoader.fromSpec(storedFieldsSpec).getLoader(ctx, null),
                                leafSourceLoader
                            );
                            try (var builder = blockLoader.builder(TestBlock.factory(), numDocs)) {
                                for (int doc = 0; doc < textValues.size(); doc++) {
                                    Object values = textValues.get(doc);
                                    storedFields.advanceTo(doc);
                                    rowReader.read(doc, storedFields, builder);
                                    final boolean fallback = exceedIgnoreAbove.test(values);
                                    assertThat(
                                        "doc=" + doc + " values=" + values + " ignore_above=" + ignoreAbove,
                                        storedFields.loaded(),
                                        equalTo(fallback)
                                    );
                                }
                                testBlock = (TestBlock) builder.build();
                            }
                        }
                    } else {
                        try (var columnReader = blockLoader.columnAtATimeReader(ctx).apply(breaker)) {
                            assertNotNull(columnReader);
                            testBlock = (TestBlock) columnReader.read(
                                TestBlock.factory(),
                                TestBlock.docs(IntStream.range(0, numDocs).toArray()),
                                0,
                                randomBoolean()
                            );
                        }
                    }
                    for (int i = 0; i < textValues.size(); i++) {
                        Object expected = textValues.get(i);
                        if (expected instanceof Collection<?> ls) {
                            expected = ls.stream().map(v -> new BytesRef(v.toString())).sorted().toList();
                        } else {
                            expected = new BytesRef(expected.toString());
                        }
                        if (testBlock.get(i) instanceof Collection<?> c) {
                            assertThat(c.stream().sorted().toList(), equalTo(expected));
                        } else {
                            assertThat(testBlock.get(i), equalTo(expected));
                        }
                    }
                }
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        return List.of();
    }

    @Override
    protected boolean supportsDocValuesSkippers() {
        return false;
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
        // text defaults to HIGH cardinality, which uses binary doc values — that path is unchanged by the write-side fix
        return DocValuesType.BINARY;
    }

    public void testDocValuesHighCardinalityNoLengthLimit() throws IOException {

        // with HIGH cardinality (binary doc values), there's no length limit
        String longValue = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);

        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "text")));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", longValue)));
        List<IndexableField> fields = doc.rootDoc().getFields("field");

        // expect no SortedSetDocValuesFields since HIGH cardinality uses binary doc values
        boolean hasSortedSetDocValues = fields.stream().anyMatch(f -> f.fieldType().docValuesType() == DocValuesType.SORTED_SET);
        assertFalse("HIGH cardinality should not use SortedSetDocValuesField", hasSortedSetDocValues);

        // verify the value is stored in binary doc values on the main field
        IndexableField binaryDocValuesField = doc.rootDoc().getByKey("field");
        assertNotNull("Value should be stored in binary doc values on the main field", binaryDocValuesField);
        assertThat(binaryDocValuesField, instanceOf(MultiValuedBinaryDocValuesField.class));

        // verify there is no fallback field since everything should be stored in binary doc values under the field's name
        TextFieldMapper textMapper = (TextFieldMapper) mapper.mappers().getMapper("field");
        String fallbackFieldName = textMapper.fieldType().syntheticSourceFallbackFieldName();
        IndexableField fallbackField = doc.rootDoc().getByKey(fallbackFieldName);
        assertNull("Fallback field should not be used for HIGH cardinality", fallbackField);
    }

    public void testSyntheticSourceWithDocValuesExceedsMaxTermLength() throws IOException {
        // create a value that exceeds MAX_TERM_LENGTH
        String longValue = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);

        MapperService mapperService = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "text").field("index", false).field("doc_values", true))
        );

        // despite the value exceeding Lucene's max term length, we still expect to synthesize it
        var syntheticSource = syntheticSource(mapperService, b -> b.field("field", longValue));
        assertEquals("{\"field\":\"" + longValue + "\"}", syntheticSource);
    }

    public void testSyntheticSourceWithDocValuesMixedLengthValues() throws IOException {
        String shortValue = "short";
        String longValue = "x".repeat(IndexWriter.MAX_TERM_LENGTH + 100);

        MapperService mapperService = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "text").field("index", false).field("doc_values", true))
        );

        var syntheticSource = syntheticSource(mapperService, b -> b.array("field", shortValue, longValue));

        // expect both values in synthetic source
        assertThat(syntheticSource, containsString(shortValue));
        assertThat(syntheticSource, containsString(longValue));
    }

    public void testSingleFallbackValueIsAcceptedWhenMultiValueFalse() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "text").field("multi_value", false)));
        String longValue = randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH + 1);
        mapper.parse(source(b -> b.field("field", longValue)));
    }

    /**
     * We have two values for a field: normal value, and a value that exceeds MAX_TERM_LENGTH.
     * <p>
     * First value routes to SortedSet doc values; second exceeds MAX_TERM_LENGTH and would route to the {@code ._original} fallback field.
     * While these are technically two separate fields, single values are enforced on a document-level, so the second value is rejected.
     */
    public void testSecondValueInFallbackFieldIsRejectedWhenMultiValueFalseAndFirstValueInRegularField() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "text").field("multi_value", false)));
        String shortValue = randomAlphanumericOfLength(5);
        String longValue = randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH + 1);
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", shortValue, longValue)))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * Mirror of {@link #testSecondValueInFallbackFieldIsRejectedWhenMultiValueFalseAndFirstValueInRegularField} with the order reversed.
     */
    public void testSecondValueInRegularFieldIsRejectedWhenMultiValueFalseAndFirstValueInFallbackField() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "text").field("multi_value", false)));
        String longValue = randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH + 1);
        String shortValue = randomAlphanumericOfLength(5);
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", longValue, shortValue)))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * We have two values for a field, both of which exceed MAX_TERM_LENGTH and would route to the {@code ._original} fallback field.
     */
    public void testSecondValueInFallbackFieldIsRejectedWhenMultiValueFalse() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(fieldMapping(b -> b.field("type", "text").field("multi_value", false)));
        String longValue1 = randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH + 1);
        String longValue2 = randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH + 1);
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", longValue1, longValue2)))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    @Override
    protected IndexOptions defaultDisabledIndexOption() {
        return IndexOptions.DOCS_AND_FREQS_AND_POSITIONS;
    }
}
