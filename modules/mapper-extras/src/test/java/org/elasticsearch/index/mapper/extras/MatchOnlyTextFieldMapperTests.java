/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.extras;

import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.CannedTokenStream;
import org.apache.lucene.tests.analysis.Token;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.ColumnarNullPolicy;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.FieldStorageVerifier;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperTestCase;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.TextFamilyFieldType;
import org.elasticsearch.index.query.MatchPhrasePrefixQueryBuilder;
import org.elasticsearch.index.query.MatchPhraseQueryBuilder;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.hamcrest.Matchers;
import org.junit.AssumptionViolatedException;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.core.Is.is;

public class MatchOnlyTextFieldMapperTests extends MapperTestCase {

    @Override
    protected Collection<Plugin> getPlugins() {
        return List.of(new MapperExtrasPlugin());
    }

    @Override
    protected Object getSampleValueForDocument() {
        return "value";
    }

    public void testExistsStandardSource() throws IOException {
        assertExistsQuery(createMapperService(fieldMapping(b -> b.field("type", "match_only_text"))));
    }

    public void testExistsSyntheticSource() throws IOException {
        assertExistsQuery(createSytheticSourceMapperService(fieldMapping(b -> b.field("type", "match_only_text"))));
    }

    public void testPhraseQueryStandardSource() throws IOException {
        assertPhraseQuery(createMapperService(fieldMapping(b -> b.field("type", "match_only_text"))));
    }

    public void testPhraseQuerySyntheticSource() throws IOException {
        assertPhraseQuery(createSytheticSourceMapperService(fieldMapping(b -> b.field("type", "match_only_text"))));
    }

    /**
     * Regression test for https://github.com/elastic/elasticsearch/issues/160320: a phrase query on a {@code match_only_text} field
     * mapped with {@code index: false} used to silently return zero hits, because phrase confirmation is seeded from postings that no
     * longer exist. It should instead be rejected clearly, the way a {@code text} field rejects phrase queries without positions.
     */
    public void testPhraseQueriesRejectedWhenNotIndexed() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "match_only_text").field("index", false)));
        SearchExecutionContext context = createSearchExecutionContext(mapperService);

        IllegalArgumentException phrase = expectThrows(
            IllegalArgumentException.class,
            () -> new MatchPhraseQueryBuilder("field", "brown fox").toQuery(context)
        );
        assertThat(phrase.getMessage(), containsString("Cannot run phrase queries on field [field] since it is not indexed"));

        IllegalArgumentException phrasePrefix = expectThrows(
            IllegalArgumentException.class,
            () -> new MatchPhrasePrefixQueryBuilder("field", "brown fo").toQuery(context)
        );
        assertThat(phrasePrefix.getMessage(), containsString("Cannot run phrase prefix queries on field [field] since it is not indexed"));
    }

    /**
     * Regression test for https://github.com/elastic/elasticsearch/issues/132352: phrase queries on
     * match_only_text fields inside nested objects must correctly load the nested source slice rather
     * than the empty source that a plain stored-source loader returns for nested child doc IDs.
     */
    public void testPhraseQueryInsideNestedObject() throws IOException {
        assertNestedPhraseQueries(false, "the quick brown fox", "the slow lazy dog", "quick brown");
    }

    /**
     * Reproduces #156803: the per-query cached source-loader leaf shares forward-only child iterators across searches, so the
     * second search re-reads the segment at a LOWER nested-child doc id and threw "Cannot find object path for document" before
     * the fix in NestedDocuments.findObjectPath. The first phrase matches the child at the higher doc id, advancing the shared
     * iterators past the lower one; both docs must land in one segment for the leaf to be shared, hence the force-merge.
     */
    public void testPhraseQueryInsideNestedObjectBackwardDocAccess() throws IOException {
        assertNestedPhraseQueries(true, "the slow lazy dog", "the quick brown fox", "quick brown", "lazy dog");
    }

    /**
     * Indexes two root documents, each with one nested child holding the given text, then runs each phrase query against
     * children.text on one shared SearchExecutionContext and asserts exactly one hit per phrase.
     */
    private void assertNestedPhraseQueries(boolean forceMerge, String firstChildText, String secondChildText, String... phrases)
        throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("children");
            b.field("type", "nested");
            b.startObject("properties");
            b.startObject("text").field("type", "match_only_text").endObject();
            b.endObject();
            b.endObject();
        }));

        withLuceneIndex(mapperService, iw -> {
            for (String childText : new String[] { firstChildText, secondChildText }) {
                ParsedDocument doc = mapperService.documentMapper().parse(source(b -> {
                    b.startArray("children");
                    b.startObject().field("text", childText).endObject();
                    b.endArray();
                }));
                iw.addDocuments(doc.docs());
            }
            if (forceMerge) {
                iw.forceMerge(1);
            }
        }, reader -> {
            DirectoryReader wrapped = ElasticsearchDirectoryReader.wrap(reader, new ShardId(mapperService.index(), 0));
            // Pass false to avoid random reader re-wrapping (e.g. SlowCompositeReaderWrapper) that would break
            // the ElasticsearchLeafReader chain needed by BitsetFilterCache to resolve the shard ID.
            SearchExecutionContext context = createSearchExecutionContext(mapperService, newSearcher(wrapped, false));
            for (String phrase : phrases) {
                NestedQueryBuilder query = new NestedQueryBuilder(
                    "children",
                    new MatchPhraseQueryBuilder("children.text", phrase),
                    ScoreMode.None
                );
                TopDocs docs = context.searcher().search(query.toQuery(context), 10);
                assertThat("phrase [" + phrase + "]", docs.totalHits.value(), equalTo(1L));
            }
        });
    }

    private void assertPhraseQuery(MapperService mapperService) throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            LuceneDocument doc = mapperService.documentMapper().parse(source(b -> b.field("field", "the quick brown fox"))).rootDoc();
            iw.addDocument(doc);
            iw.close();
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                SearchExecutionContext context = createSearchExecutionContext(mapperService, newSearcher(reader));
                MatchPhraseQueryBuilder queryBuilder = new MatchPhraseQueryBuilder("field", "brown fox");
                TopDocs docs = context.searcher().search(queryBuilder.toQuery(context), 1);
                assertThat(docs.totalHits.value(), equalTo(1L));
                assertThat(docs.totalHits.relation(), equalTo(TotalHits.Relation.EQUAL_TO));
                assertThat(docs.scoreDocs[0].doc, equalTo(0));
            }
        }
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerUpdateCheck(
            "meta",
            b -> { b.field("meta", Collections.singletonMap("format", "mysql.access")); },
            m -> assertEquals(Collections.singletonMap("format", "mysql.access"), m.fieldType().meta())
        );
        checker.registerConflictCheck("doc_values", b -> b.field("doc_values", true));
        checker.registerIgnoredParameter("multi_value");
        checker.registerIgnoredParameter("nullability");
        checker.registerIgnoredParameter("on_failure");
        checker.registerConflictCheck("index", b -> b.field("index", false));
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", "match_only_text");
    }

    public void testExplicitDocValuesFalseMatchesDefault() throws IOException {
        assertExplicitDocValuesFalseMatchesDisabledDefault();
    }

    @Override
    protected void minimalStoreMapping(XContentBuilder b) throws IOException {
        // 'store' is always true
        minimalMapping(b);
    }

    public void testDefaults() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        assertEquals(Strings.toString(fieldMapping(this::minimalMapping)), mapper.mappingSource().toString());

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());

        assertEquals("1234", fields.get(0).stringValue());

        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.omitNorms(), equalTo(true));
        assertTrue(fieldType.tokenized());
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.DOCS));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.NONE, fieldType.docValuesType());
    }

    public void testNullConfigValuesFail() throws MapperParsingException {
        Exception e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(fieldMapping(b -> b.field("type", "match_only_text").field("meta", (String) null)))
        );
        assertThat(e.getMessage(), containsString("[meta] on mapper [field] of type [match_only_text] must not have a [null] value"));
    }

    public void testSimpleMerge() throws IOException {
        XContentBuilder startingMapping = fieldMapping(b -> b.field("type", "match_only_text"));
        MapperService mapperService = createMapperService(startingMapping);
        assertThat(mapperService.documentMapper().mappers().getMapper("field"), instanceOf(MatchOnlyTextFieldMapper.class));

        merge(mapperService, startingMapping);
        assertThat(mapperService.documentMapper().mappers().getMapper("field"), instanceOf(MatchOnlyTextFieldMapper.class));

        XContentBuilder newField = mapping(b -> {
            b.startObject("field").field("type", "match_only_text").startObject("meta").field("key", "value").endObject().endObject();
            b.startObject("other_field").field("type", "keyword").endObject();
        });
        merge(mapperService, newField);
        assertThat(mapperService.documentMapper().mappers().getMapper("field"), instanceOf(MatchOnlyTextFieldMapper.class));
        assertThat(mapperService.documentMapper().mappers().getMapper("other_field"), instanceOf(KeywordFieldMapper.class));
    }

    public void testDisabledSource() throws IOException {
        XContentBuilder mapping = XContentFactory.jsonBuilder().startObject().startObject("_doc");
        {
            mapping.startObject("properties");
            {
                mapping.startObject("foo");
                {
                    mapping.field("type", "match_only_text");
                }
                mapping.endObject();
            }
            mapping.endObject();

            mapping.startObject("_source");
            {
                mapping.field("enabled", false);
            }
            mapping.endObject();
        }
        mapping.endObject().endObject();

        MapperService mapperService = createMapperService(mapping);
        MappedFieldType ft = mapperService.fieldType("foo");
        SearchExecutionContext context = createSearchExecutionContext(mapperService);
        TokenStream ts = new CannedTokenStream(new Token("a", 0, 3), new Token("b", 4, 7));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> ft.phraseQuery(ts, 0, true, context));
        assertThat(e.getMessage(), Matchers.containsString("cannot run positional queries since [_source] is disabled"));

        // Term queries are ok
        ft.termQuery("a", context); // no exception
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
        assertFalse("match_only_text doesn't support ignoreMalformed", ignoreMalformed);
        return new MatchOnlyTextSyntheticSourceSupport();
    }

    static class MatchOnlyTextSyntheticSourceSupport implements SyntheticSourceSupport {
        @Override
        public SyntheticSourceExample example(int maxValues) {
            if (randomBoolean()) {
                Tuple<String, String> v = generateValue();
                return new SyntheticSourceExample(v.v1(), v.v2(), this::mapping);
            }
            List<Tuple<String, String>> values = randomList(1, maxValues, this::generateValue);
            List<String> in = values.stream().map(Tuple::v1).toList();
            List<String> outList = values.stream().map(Tuple::v2).toList();
            Object out = outList.size() == 1 ? outList.get(0) : outList;
            return new SyntheticSourceExample(in, out, this::mapping);
        }

        private Tuple<String, String> generateValue() {
            String v = randomList(1, 10, () -> randomAlphaOfLength(5)).stream().collect(Collectors.joining(" "));
            return Tuple.tuple(v, v);
        }

        private void mapping(XContentBuilder b) throws IOException {
            b.field("type", "match_only_text");
        }

        @Override
        public List<SyntheticSourceInvalidExample> invalidExample() throws IOException {
            return List.of();
        }
    }

    public void testDocValues() throws IOException {
        MapperService mapper = createMapperService(fieldMapping(b -> b.field("type", "match_only_text")));
        assertScriptDocValues(mapper, "foo", equalTo(List.of("foo")));
    }

    public void testDocValuesLoadedFromSynthetic() throws IOException {
        MapperService mapper = createSytheticSourceMapperService(fieldMapping(b -> b.field("type", "match_only_text")));
        assertScriptDocValues(mapper, "foo", equalTo(List.of("foo")));
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        throw new AssumptionViolatedException("not supported");
    }

    public void testStoreParameterDefaultsSyntheticSource() throws IOException {
        var indexSettingsBuilder = getIndexSettingsBuilder();
        indexSettingsBuilder.put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic");
        var indexSettings = indexSettingsBuilder.build();

        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "match_only_text");
            b.endObject();
        });
        DocumentMapper mapper = createMapperService(indexSettings, mapping).documentMapper();

        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        {
            List<IndexableField> fields = doc.rootDoc().getFields("name");
            IndexableFieldType fieldType = fields.get(0).fieldType();
            assertThat(fieldType.stored(), is(false));
        }
        {
            List<IndexableField> fields = doc.rootDoc().getFields("name._original");
            IndexableFieldType fieldType = fields.get(0).fieldType();
            assertThat(fieldType.stored(), is(true));
        }
    }

    public void testLoadSyntheticSourceFromStringOrBytesRef() throws IOException {
        var mappings = mapping(b -> {
            b.startObject("field1").field("type", "match_only_text").endObject();
            b.startObject("field2").field("type", "match_only_text").endObject();
        });
        var settings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();
        DocumentMapper mapper = createMapperService(IndexVersions.UPGRADE_TO_LUCENE_10_2_2, settings, () -> true, mappings)
            .documentMapper();

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);

            LuceneDocument document = new LuceneDocument();
            document.add(new StringField("field1", "foo", Field.Store.NO));
            document.add(new StoredField("field1._original", "foo"));

            document.add(new StringField("field2", "bar", Field.Store.NO));
            document.add(new StoredField("field2._original", new BytesRef("bar")));

            iw.addDocument(document);
            iw.close();

            try (DirectoryReader indexReader = wrapInMockESDirectoryReader(DirectoryReader.open(directory))) {
                String syntheticSource = syntheticSource(mapper, null, indexReader, 0);
                assertEquals("{\"field1\":\"foo\",\"field2\":\"bar\"}", syntheticSource);
            }
        }
    }

    public void testStoring() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "match_only_text");
            b.endObject();
        });

        // when
        DocumentMapper mapper = createMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false since match only text fields don't store anything
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // match only text fields don't store anything
        FieldStorageVerifier.forField("name", doc.rootDoc()).verify();
    }

    public void testStoringWhenSyntheticSourceIsEnabled() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "match_only_text");
            b.endObject();
        });

        // when
        DocumentMapper mapper = createSytheticSourceMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false since match only text fields don't store anything
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the field should be stored in a fallback stored field field name._original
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
            b.field("type", "match_only_text");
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

        // expect store to default to false since match only text fields don't store anything
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // logsdb indices use binary doc values
        // the field should be stored in a fallback binary doc values field name._original
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndThereIsAParentField() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("parent");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("child");
            b.field("type", "match_only_text");
            b.endObject();
            b.endObject();
            b.endObject();
        });

        // when
        DocumentMapper mapper = createSytheticSourceMapperService(mapping).documentMapper();

        // then
        var source = source(b -> b.field("parent", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // the match_only_text field should not store anything - storage is handled by the parent field
        FieldStorageVerifier.forField("parent.child", doc.rootDoc()).verify();

        // the parent keyword field sores in doc values by default
        FieldStorageVerifier.forField("parent", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndThereIsAKeywordMultiField() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "match_only_text");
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

        // the match_only_text field should not store anything - storage is delegated to the keyword multi-field
        FieldStorageVerifier.forField("name", doc.rootDoc()).verify();

        // the keyword multi-field should store in doc values by default
        FieldStorageVerifier.forField("name.keyword", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndThereIsAKeywordMultiFieldWithIgnoreAbove() throws IOException {
        // given
        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "match_only_text");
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

        // then - value exceeds ignore_above
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the field should stored in a fallback stored field field name._original since keyword cannot act as delegate due to the value
        // exceeding ignore_above
        FieldStorageVerifier.forField("name", doc.rootDoc()).expectStoredField().verify();

        // there should be nothing stored by the keyword multi field since the value exceeds ignore_above
        FieldStorageVerifier.forField("name.keyword", doc.rootDoc()).verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    public void testStoringWhenSyntheticSourceIsEnabledAndThereIsAKeywordMultiFieldWithIgnoreAboveInLogsDbIndices() throws IOException {
        // given
        var indexSettingsBuilder = getIndexSettingsBuilder().put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic")
            .put(IndexSettings.MODE.getKey(), "logsdb");
        var indexSettings = indexSettingsBuilder.build();

        var mapping = mapping(b -> {
            b.startObject("name");
            b.field("type", "match_only_text");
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

        // then - value exceeds ignore_above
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
        // the field should stored in a fallback binary doc values field name._original since keyword cannot act as delegate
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
            b.field("type", "match_only_text");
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

        // then - value does not exceed ignore_above
        var source = source(b -> b.field("name", "quick brown fox"));
        ParsedDocument doc = mapper.parse(source);

        // expect store to default to false
        List<IndexableField> fields = doc.rootDoc().getFields("name");
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.stored(), is(false));

        // the match_only_text field should not store anything - storage is delegated to the keyword multi-field
        FieldStorageVerifier.forField("name", doc.rootDoc()).verify();

        // the keyword multi-field should store in doc values
        FieldStorageVerifier.forField("name.keyword", doc.rootDoc()).expectDocValues().verify();

        assertIgnoredSourceIsEmpty(doc);
    }

    /**
     * Tests that phrase queries work correctly for a match_only_text field that is a sub-field of a keyword field
     * with ignore_above set, when the index was created before STORE_IGNORED_KEYWORDS_IN_BINARY_DOC_VALUES.
     */
    public void testPhraseQueryWithMatchOnlyTextSubFieldOfKeywordWithIgnoreAboveOnOldIndex() throws IOException {
        var settings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();

        // use a low ignore_above value so the test value exceeds it and triggers the fallback storage
        var mapping = mapping(b -> {
            b.startObject("parent");
            b.field("type", "keyword");
            b.field("ignore_above", 5);
            b.startObject("fields");
            b.startObject("text");
            b.field("type", "match_only_text");
            b.endObject();
            b.endObject();
            b.endObject();
        });

        // use an index version before STORE_IGNORED_KEYWORDS_IN_BINARY_DOC_VALUES
        MapperService mapperService = createMapperService(IndexVersions.DISK_BBQ_LICENSE_ENFORCEMENT, settings, () -> true, mapping);

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            LuceneDocument doc = mapperService.documentMapper()
                .parse(source(b -> b.field("parent", "this value exceeds ignore_above")))
                .rootDoc();
            iw.addDocument(doc);
            iw.close();

            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                SearchExecutionContext context = createSearchExecutionContext(mapperService, newSearcher(reader));
                // this triggers getValueFetcherProvider() -> parentFieldFetcher() -> ignoredValuesDocValuesFieldFetcher()
                MatchPhraseQueryBuilder queryBuilder = new MatchPhraseQueryBuilder("parent.text", "this value exceeds");
                TopDocs docs = context.searcher().search(queryBuilder.toQuery(context), 1);
                assertThat(docs.totalHits.value(), equalTo(1L));
                assertThat(docs.totalHits.relation(), equalTo(TotalHits.Relation.EQUAL_TO));
            }
        }
    }

    /**
     * Tests that phrase queries work correctly for a match_only_text field with a keyword delegate (multi-field)
     * that has ignore_above set, when the index was created before STORE_FALLBACK_MOT_FIELDS_IN_BINARY_DOC_VALUES.
     */
    public void testPhraseQueryWithMatchOnlyTextWithKeywordDelegateWithIgnoreAboveOnOldIndex() throws IOException {
        var settings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();

        // use a low ignore_above value so the test value exceeds it and triggers the fallback storage
        var mapping = mapping(b -> {
            b.startObject("field");
            b.field("type", "match_only_text");
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            b.field("ignore_above", 5);
            b.endObject();
            b.endObject();
            b.endObject();
        });

        // use STORE_FALLBACK_TEXT_FIELDS_IN_BINARY_DOC_VALUES which is just before STORE_FALLBACK_MOT_FIELDS_IN_BINARY_DOC_VALUES
        MapperService mapperService = createMapperService(
            IndexVersions.STORE_FALLBACK_TEXT_FIELDS_IN_BINARY_DOC_VALUES,
            settings,
            () -> true,
            mapping
        );

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            LuceneDocument doc = mapperService.documentMapper()
                .parse(source(b -> b.field("field", "this value exceeds ignore_above")))
                .rootDoc();
            iw.addDocument(doc);
            iw.close();

            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                SearchExecutionContext context = createSearchExecutionContext(mapperService, newSearcher(reader));
                // this triggers getValueFetcherProvider() -> delegateFieldFetcher() -> fallbackFetcher
                MatchPhraseQueryBuilder queryBuilder = new MatchPhraseQueryBuilder("field", "this value exceeds");
                TopDocs docs = context.searcher().search(queryBuilder.toQuery(context), 1);
                assertThat(docs.totalHits.value(), equalTo(1L));
                assertThat(docs.totalHits.relation(), equalTo(TotalHits.Relation.EQUAL_TO));
            }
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
        // match_only_text defaults to HIGH cardinality, which uses binary doc values — that path is unchanged by the write-side fix
        return DocValuesType.BINARY;
    }

    public void testDocValuesDisabledByDefault() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "match_only_text")));
        MappedFieldType fieldType = mapperService.fieldType("field");
        assertFalse("doc_values should be disabled by default", fieldType.hasDocValues());
    }

    public void testDocValuesEnabled() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "match_only_text").field("doc_values", true)));
        MappedFieldType fieldType = mapperService.fieldType("field");
        assertTrue("doc_values should be enabled", fieldType.hasDocValues());
    }

    /**
     * {@code match_only_text} is the same family, so a predicate over its value is answered from the values it keeps:
     * the document whose value is {@code quick} answers a term, and the one that merely holds that token does not.
     */
    public void testPredicatesOverTheValuesItKeeps() throws IOException {
        final Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        final MapperService mapperService = createMapperService(
            settings,
            mapping(b -> b.startObject("field").field("type", "match_only_text").endObject())
        );
        final TextFamilyFieldType field = (TextFamilyFieldType) mapperService.fieldType("field");
        assertNotNull(field.valueQueries());

        withLuceneIndex(mapperService, iw -> {
            for (String doc : List.of("the quick brown fox", "quick")) {
                iw.addDocument(mapperService.documentMapper().parse(source(b -> b.field("field", doc))).rootDoc());
            }
        }, reader -> {
            final IndexSearcher searcher = newSearcher(reader);
            final SearchExecutionContext context = createSearchExecutionContext(mapperService);
            assertEquals(1, searcher.count(field.termLikeQuery("quick", context)));
            assertEquals(0, searcher.count(field.termLikeQuery("brown", context)));
            assertEquals(1, searcher.count(field.wildcardLikeQuery("the quick*", null, false, context)));
        });
    }

    public void testColumnarArrayOrderRoundTrip() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        String v1 = randomAlphanumericOfLength(4);
        String v2 = randomAlphanumericOfLength(4);
        String v3 = randomAlphanumericOfLength(4);
        // Whether the null keeps its place: the newest version before the change keeps it, the current one drops it while the flag is on.
        Map<IndexVersion, Boolean> nullKeptByVersion = Map.of(
            IndexVersion.current(),
            ColumnarNullPolicy.FEATURE_FLAG.isEnabled() == false,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG),
            true
        );
        for (Map.Entry<IndexVersion, Boolean> nullKept : nullKeptByVersion.entrySet()) {
            DocumentMapper mapper = createMapperService(
                nullKept.getKey(),
                settings,
                mapping(b -> b.startObject("field").field("type", "match_only_text").field("doc_values", true).endObject())
            ).documentMapper();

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
     * match_only_text doc_values have used the SeparateCount format (with a parallel .counts numeric doc values field) since their
     * introduction in 9.4.0. This test pins that contract for the current index version.
     */
    public void testDocValuesUsesSeparateCountFormat() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "match_only_text").field("doc_values", true)));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", randomAlphanumericOfLength(10))));

        assertFalse(
            "primary match_only_text doc_values must be written in SeparateCount format (with .counts companion) for the current "
                + "index version",
            doc.rootDoc().getFields("field.counts").isEmpty()
        );
    }

    /**
     * match_only_text doc_values were introduced in 9.4.0 using the SeparateCount format. Regardless of indexCreatedVersion, the primary
     * doc values write path must produce SeparateCount output so the read path can decode it.
     */
    public void testDocValuesUsesSeparateCountFormatForPreviousIndexVersion() throws IOException {
        IndexVersion legacyVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES);
        DocumentMapper mapper = createMapperService(
            legacyVersion,
            fieldMapping(b -> b.field("type", "match_only_text").field("doc_values", true))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", randomAlphanumericOfLength(10))));

        assertFalse(
            "primary match_only_text doc_values must be written in SeparateCount format (with .counts companion) even for legacy "
                + "index versions",
            doc.rootDoc().getFields("field.counts").isEmpty()
        );
    }

    public void testDocValuesEnabledByDefaultWhenIndexModeIsColumnar() throws IOException {
        assertDocValuesEnabledByDefaultInColumnarMode(IndexMode.COLUMNAR);
    }

    public void testDocValuesEnabledByDefaultWhenIndexModeIsColumnarLogsdb() throws IOException {
        assertDocValuesEnabledByDefaultInColumnarMode(IndexMode.LOGSDB_COLUMNAR);
    }

    private void assertDocValuesEnabledByDefaultInColumnarMode(IndexMode indexMode) throws IOException {
        var indexSettingsBuilder = getIndexSettingsBuilder().put(IndexSettings.MODE.getKey(), indexMode.getName());
        Settings indexSettings = indexSettingsBuilder.build();

        DocumentMapper mapper = createMapperService(
            indexSettings,
            mapping(b -> b.startObject("field").field("type", "match_only_text").endObject())
        ).documentMapper();
        MatchOnlyTextFieldMapper fieldMapper = (MatchOnlyTextFieldMapper) mapper.mappers().getMapper("field");
        MatchOnlyTextFieldMapper.MatchOnlyTextFieldType fieldType = fieldMapper.fieldType();

        // Strictly columnar indices read field values from doc values, so doc values are on by default even without an explicit doc_values.
        assertTrue(fieldType.hasDocValues());

        ParsedDocument doc = mapper.parse(source(b -> {
            b.field("@timestamp", "2024-01-01T00:00:00Z");
            b.field("field", randomAlphanumericOfLength(10));
        }));
        boolean hasDocValuesField = false;
        for (IndexableField field : doc.rootDoc().getFields("field")) {
            if (field.fieldType().docValuesType() == DocValuesType.BINARY) {
                hasDocValuesField = true;
            }
        }
        assertTrue("Should have a doc_values field in columnar mode by default", hasDocValuesField);
    }

    public void testKeepsOwnDocValuesInColumnarMode() throws IOException {
        // In columnar mode a match_only_text field always keeps its own doc values and reconstructs _source from them,
        // regardless of any keyword multi-field. A keyword multi-field is never used as a doc-values delegate.
        assertKeepsOwnDocValues(b -> {});
        assertKeepsOwnDocValues(b -> b.field("null_value", "NULL"));
        assertKeepsOwnDocValues(b -> b.field("ignore_above", 10));
        assertKeepsOwnDocValues(b -> b.field("doc_values", false));
        assertWarnings(
            "The [doc_values] parameter of field [keyword] is ignored in columnar index modes, because doc values are always enabled. "
                + "Remove the parameter."
        );
    }

    private void assertKeepsOwnDocValues(CheckedConsumer<XContentBuilder, IOException> keywordConfig) throws IOException {
        var indexSettingsBuilder = getIndexSettingsBuilder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName());
        Settings indexSettings = indexSettingsBuilder.build();

        DocumentMapper mapper = createMapperService(indexSettings, mapping(b -> {
            b.startObject("field");
            b.field("type", "match_only_text");
            b.startObject("fields");
            b.startObject("keyword");
            b.field("type", "keyword");
            keywordConfig.accept(b);
            b.endObject();
            b.endObject();
            b.endObject();
        })).documentMapper();

        MatchOnlyTextFieldMapper fieldMapper = (MatchOnlyTextFieldMapper) mapper.mappers().getMapper("field");
        assertTrue("field keeps its own doc values in columnar mode", fieldMapper.fieldType().hasDocValues());

        ParsedDocument doc = mapper.parse(source(b -> {
            b.field("@timestamp", "2024-01-01T00:00:00Z");
            b.array("field", randomAlphanumericOfLength(8), randomAlphanumericOfLength(8));
        }));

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
        assertTrue("field's own binary doc values", hasOwnBinaryDocValues);
        // High-cardinality columnar fields store values in document order in their own binary doc values, never via a sidecar offsets
        // field.
        assertFalse("field's own offsets sidecar", hasOwnOffsets);
        assertTrue("field stores array values in order", fieldMapper.storesArrayValuesInOrder());
    }

    public void testDocValuesExplicitlyDisabled() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "match_only_text").field("doc_values", false)));
        MappedFieldType fieldType = mapperService.fieldType("field");
        assertFalse("doc_values should be disabled", fieldType.hasDocValues());
    }

    public void testPhraseQueryWithDocValuesEnabled() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "match_only_text").field("doc_values", true)));

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            LuceneDocument doc = mapperService.documentMapper().parse(source(b -> b.field("field", "the quick brown fox"))).rootDoc();
            iw.addDocument(doc);
            iw.close();
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                SearchExecutionContext context = createSearchExecutionContext(mapperService, newSearcher(reader));
                MatchPhraseQueryBuilder queryBuilder = new MatchPhraseQueryBuilder("field", "brown fox");
                TopDocs docs = context.searcher().search(queryBuilder.toQuery(context), 1);
                assertThat(docs.totalHits.value(), equalTo(1L));
                assertThat(docs.totalHits.relation(), equalTo(TotalHits.Relation.EQUAL_TO));
            }
        }
    }

    public void testIndexUnicodeSurrogatePairs() throws IOException {
        var mapping = mapping(b -> {
            b.startObject("field");
            b.field("type", "match_only_text");
            b.endObject();
        });
        var mapperService = createSytheticSourceMapperService(mapping);

        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 128; i++) {
            sb.append(Character.toChars(0x13000 + (i % 48)));
        }

        var source = source(b -> b.field("field", sb.toString()));

        try (Directory directory = newDirectory()) {
            IndexWriterConfig conf = new IndexWriterConfig();
            IndexWriter iw = new IndexWriter(directory, conf);
            LuceneDocument doc = mapperService.documentMapper().parse(source).rootDoc();
            iw.addDocument(doc);
            iw.close();

            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                SearchExecutionContext context = createSearchExecutionContext(mapperService, newSearcher(reader));
                MatchPhraseQueryBuilder queryBuilder = new MatchPhraseQueryBuilder("field", sb.toString());
                TopDocs docs = context.searcher().search(queryBuilder.toQuery(context), 1);
                assertThat(docs.totalHits.value(), equalTo(1L));
                assertThat(docs.totalHits.relation(), equalTo(TotalHits.Relation.EQUAL_TO));
            }
        }
    }

    /**
     * Phrase query on a multi-value document in columnar mode. Before the fix this crashed with an invalid-vInt error because
     * {@code ReanalyzingTextQuery}'s position-confirming phase read {@code ArrayOrderInlineNull} bytes through the
     * {@code SeparateCount} decoder. Tests the regression fix in
     * {@link MatchOnlyTextFieldMapper.MatchOnlyTextFieldType#getValueFetcherProvider}.
     */
    public void testPhraseQueryMatchesValueInMultiValueArrayColumnarArrayOrder() throws IOException {
        MapperService mapperService = columnarArrayOrderMapperService();

        withLuceneIndex(mapperService, iw -> {
            // doc 0: phrase "brown fox" present in first value
            iw.addDocument(
                mapperService.documentMapper().parse(source(b -> b.array("field", "the quick brown fox", "lazy dog"))).rootDoc()
            );
            // doc 1: phrase absent (neither value contains "brown fox")
            iw.addDocument(mapperService.documentMapper().parse(source(b -> b.array("field", "the lazy dog", "jumped high"))).rootDoc());
        }, reader -> {
            var context = createSearchExecutionContext(mapperService, newSearcher(reader));
            TopDocs docs = context.searcher().search(new MatchPhraseQueryBuilder("field", "brown fox").toQuery(context), 2);
            assertThat("phrase should match exactly one document", docs.totalHits.value(), equalTo(1L));
            assertThat(docs.totalHits.relation(), equalTo(TotalHits.Relation.EQUAL_TO));
            assertThat("the matching document must be doc 0", docs.scoreDocs[0].doc, equalTo(0));
        });
    }

    public void testPhraseQueryMatchesSingleValueDocumentColumnarArrayOrder() throws IOException {
        MapperService mapperService = columnarArrayOrderMapperService();

        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(mapperService.documentMapper().parse(source(b -> b.field("field", "the quick brown fox"))).rootDoc());
        }, reader -> {
            var context = createSearchExecutionContext(mapperService, newSearcher(reader));
            TopDocs docs = context.searcher().search(new MatchPhraseQueryBuilder("field", "brown fox").toQuery(context), 1);
            assertThat(docs.totalHits.value(), equalTo(1L));
            assertThat(docs.totalHits.relation(), equalTo(TotalHits.Relation.EQUAL_TO));
            assertThat(docs.scoreDocs[0].doc, equalTo(0));
        });
    }

    /**
     * Nulls interleaved in the array: the {@code ArrayOrderInlineNull} encoder writes an inline {@code 0}-length marker for each null
     * slot; the decoder must skip those nulls and correctly expose the non-null values for the phrase-confirmation scan.
     */
    public void testPhraseQueryWithNullsInArrayColumnarArrayOrder() throws IOException {
        MapperService mapperService = columnarArrayOrderMapperService();

        withLuceneIndex(mapperService, iw -> {
            // doc 0: phrase "brown fox" present; nulls interleaved
            iw.addDocument(
                mapperService.documentMapper()
                    .parse(source(b -> b.startArray("field").nullValue().value("the quick brown fox").nullValue().endArray()))
                    .rootDoc()
            );
            // doc 1: no match; also contains a null
            iw.addDocument(
                mapperService.documentMapper().parse(source(b -> b.startArray("field").nullValue().value("lazy dog").endArray())).rootDoc()
            );
        }, reader -> {
            var context = createSearchExecutionContext(mapperService, newSearcher(reader));
            TopDocs docs = context.searcher().search(new MatchPhraseQueryBuilder("field", "brown fox").toQuery(context), 2);
            assertThat("phrase should match exactly one document", docs.totalHits.value(), equalTo(1L));
            assertThat(docs.scoreDocs[0].doc, equalTo(0));
        });
    }

    /**
     * All-null array: the {@code ArrayOrderInlineNull} encoder writes no binary blob; the phrase query must not match.
     */
    public void testPhraseQueryDoesNotMatchAllNullArrayColumnarArrayOrder() throws IOException {
        MapperService mapperService = columnarArrayOrderMapperService();

        withLuceneIndex(mapperService, iw -> {
            iw.addDocument(
                mapperService.documentMapper().parse(source(b -> b.startArray("field").nullValue().nullValue().endArray())).rootDoc()
            );
        }, reader -> {
            var context = createSearchExecutionContext(mapperService, newSearcher(reader));
            TopDocs docs = context.searcher().search(new MatchPhraseQueryBuilder("field", "brown fox").toQuery(context), 1);
            assertThat("phrase must not match an all-null array", docs.totalHits.value(), equalTo(0L));
        });
    }

    // Use COLUMNAR rather than LOGSDB_COLUMNAR: both are strict-columnar and trigger the same ArrayOrderInlineNull code path, but
    // LOGSDB_COLUMNAR requires a @timestamp field in every document which complicates the test setup.
    private MapperService columnarArrayOrderMapperService() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "match_only_text")));
        // Sanity: confirm we are exercising the ArrayOrderInlineNull path.
        assertTrue(
            "match_only_text in columnar mode must use ArrayOrderInlineNull format (arrayOrderBinaryDocValues=true)",
            mapperService.documentMapper().mappers().getMapper("field").storesArrayValuesInOrder()
        );
        return mapperService;
    }

    @Override
    protected IndexOptions defaultDisabledIndexOption() {
        return IndexOptions.DOCS;
    }
}
