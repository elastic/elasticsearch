/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.column.BinaryColumn;
import org.apache.lucene.document.column.Column;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.Term;
import org.apache.lucene.queryparser.classic.ParseException;
import org.apache.lucene.queryparser.classic.QueryParser;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermRangeQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.store.BaseDirectoryWrapper;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IntsRef;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.ByteRunnable;
import org.apache.lucene.util.automaton.FiniteStringsIterator;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.columnar.ColumnarFormat;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.RegexpComplement;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.unit.Fuzziness;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.cache.bitset.BitsetFilterCache;
import org.elasticsearch.index.codec.PerFieldFormatSupplier;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.mapper.BatchMappingContext;
import org.elasticsearch.index.mapper.BinaryDocValuesFormat;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MapperMetrics;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperTestCase;
import org.elasticsearch.index.mapper.Mapping;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.index.mapper.NestedLookup;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.SearchExecutionContextHelper;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.sourcebatch.MappedColumns;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.wildcard.Wildcard;
import org.elasticsearch.xpack.wildcard.mapper.WildcardFieldMapper.Builder;
import org.elasticsearch.xpack.wildcard.mapper.WildcardFieldMapper.WildcardFieldType;
import org.elasticsearch.xpack.wildcard.mapper.WildcardFieldMapper.WildcardFieldType.QueryNgram;
import org.junit.After;
import org.junit.AssumptionViolatedException;
import org.junit.Before;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static java.util.Collections.emptyMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class WildcardFieldMapperTests extends MapperTestCase {

    static SearchExecutionContext createMockSearchExecutionContext(boolean allowExpensiveQueries, IndexVersion version) {
        SearchExecutionContext searchExecutionContext = mock(SearchExecutionContext.class);
        when(searchExecutionContext.allowExpensiveQueries()).thenReturn(allowExpensiveQueries);
        when(searchExecutionContext.indexVersionCreated()).thenReturn(version);
        return searchExecutionContext;
    }

    private static final String KEYWORD_FIELD_NAME = "keyword_field";
    private static final String WILDCARD_FIELD_NAME = "wildcard_field";
    public static final SearchExecutionContext MOCK_CONTEXT = createMockSearchExecutionContext(true, IndexVersion.current());

    static final int MAX_FIELD_LENGTH = 30;
    static WildcardFieldMapper wildcardFieldType;
    static WildcardFieldMapper wildcardFieldType79;
    static KeywordFieldMapper keywordFieldType;
    private DirectoryReader rewriteReader;
    private BaseDirectoryWrapper rewriteDir;

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return Collections.singleton(new Wildcard());
    }

    @Override
    protected boolean supportsStoredFields() {
        return false;
    }

    @Before
    public void initWildcardFieldTypes() throws Exception {
        Builder builder = new WildcardFieldMapper.Builder(WILDCARD_FIELD_NAME, IndexVersion.current());
        builder.ignoreAbove(MAX_FIELD_LENGTH);
        wildcardFieldType = builder.build(MapperBuilderContext.root(false, false));

        Builder builder79 = new WildcardFieldMapper.Builder(WILDCARD_FIELD_NAME, IndexVersions.V_7_9_0);
        wildcardFieldType79 = builder79.build(MapperBuilderContext.root(false, false));

        org.elasticsearch.index.mapper.KeywordFieldMapper.Builder kwBuilder = new KeywordFieldMapper.Builder(
            KEYWORD_FIELD_NAME,
            defaultIndexSettings()
        );
        keywordFieldType = kwBuilder.build(MapperBuilderContext.root(false, false));

        rewriteDir = newDirectory();
        IndexWriterConfig iwc = newIndexWriterConfig(WildcardFieldMapper.WILDCARD_ANALYZER_7_10);
        RandomIndexWriter iw = new RandomIndexWriter(random(), rewriteDir, iwc);

        // Create a string that is too large and will not be indexed
        String docContent = "a";
        Document doc = new Document();
        LuceneDocument parseDoc = new LuceneDocument();
        addFields(parseDoc, doc, docContent);
        indexDoc(parseDoc, doc, iw);

        iw.forceMerge(1);
        rewriteReader = iw.getReader();
        iw.close();
    }

    @After
    public void closeRewriteIndex() throws Exception {
        try {
            rewriteReader.close();
            rewriteDir.close();
        } catch (Exception ignoreCloseFailure) {
            // allow any superclass tear down logic to continue
        }
    }

    public void testTooBigKeywordField() throws IOException {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = newIndexWriterConfig(WildcardFieldMapper.WILDCARD_ANALYZER_7_10);
        iwc.setMergePolicy(newTieredMergePolicy(random()));
        RandomIndexWriter iw = new RandomIndexWriter(random(), dir, iwc);

        // Create a string that is too large and will not be indexed
        String docContent = "a" + randomABString(MAX_FIELD_LENGTH);
        Document doc = new Document();
        LuceneDocument parseDoc = new LuceneDocument();
        addFields(parseDoc, doc, docContent);
        indexDoc(parseDoc, doc, iw);

        iw.forceMerge(1);
        DirectoryReader reader = iw.getReader();
        IndexSearcher searcher = newSearcher(reader);
        iw.close();

        Query wildcardFieldQuery = wildcardFieldType.fieldType().wildcardQuery("*a*", null, null);
        TopDocs wildcardFieldTopDocs = searcher.search(wildcardFieldQuery, 10, Sort.INDEXORDER);
        assertThat(wildcardFieldTopDocs.totalHits.value(), equalTo(1L));

        reader.close();
        dir.close();
    }

    public void testBinaryDvConfirmationChecksCircuitBreaker() throws IOException {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = newIndexWriterConfig(WildcardFieldMapper.WILDCARD_ANALYZER_7_10);
        iwc.setMergePolicy(newTieredMergePolicy(random()));
        RandomIndexWriter iw = new RandomIndexWriter(random(), dir, iwc);

        Document doc = new Document();
        LuceneDocument parseDoc = new LuceneDocument();
        addFields(parseDoc, doc, randomAlphaOfLength(5) + "a" + randomAlphaOfLength(5));
        indexDoc(parseDoc, doc, iw);
        iw.forceMerge(1);
        DirectoryReader reader = iw.getReader();
        iw.close();

        // The real trip path (child breaker -> parent real-heap sampling) cannot be triggered deterministically from a unit test, so we
        // substitute a breaker that trips on the confirmation query's doc-values checkpoint to verify it consults the request breaker
        // and reserves the decode buffer size. Calls under other labels (e.g. the guarded wildcard automaton build) are let through: they
        // are
        // covered elsewhere and would otherwise trip before the charge under test ever runs.
        AtomicLong checkpointedBytes = new AtomicLong(-1);
        CircuitBreaker breaker = new NoopCircuitBreaker("test") {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if ("binary_doc_values_decode".equals(label)) {
                    checkpointedBytes.set(bytes);
                    throw new CircuitBreakingException("test trip", Durability.TRANSIENT);
                }
            }
        };

        ContextIndexSearcher searcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true
        );
        searcher.setCircuitBreaker(breaker);

        Query wildcardFieldQuery = wildcardFieldType.fieldType().wildcardQuery("*a*", null, null);
        expectThrows(CircuitBreakingException.class, () -> searcher.count(wildcardFieldQuery));
        // The decode buffer is reserved up front, before any buffer is allocated.
        assertThat(checkpointedBytes.get(), greaterThan(0L));

        // With no breaker configured the confirmation query runs normally.
        searcher.setCircuitBreaker(null);
        assertThat(searcher.count(wildcardFieldQuery), equalTo(1));

        reader.close();
        dir.close();
    }

    public void testIgnoreAbove() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "wildcard").field("ignore_above", 5)));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "elk")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        fields = doc.rootDoc().getFields("_ignored");
        assertEquals(0, fields.size());

        doc = mapper.parse(source(b -> b.field("field", "elasticsearch")));
        fields = doc.rootDoc().getFields("field");
        assertEquals(0, fields.size());

        fields = doc.rootDoc().getFields("_ignored");
        assertEquals(2, fields.size());
        assertTrue(fields.stream().anyMatch(field -> "field".equals(field.stringValue())));
    }

    public void testBWCIndexVersion() throws IOException {
        // Create old format index using wildcard ngram analyzer used in 7.9 launch
        Directory dir = newDirectory();
        IndexWriterConfig iwc = newIndexWriterConfig(WildcardFieldMapper.WILDCARD_ANALYZER_7_9);
        iwc.setMergePolicy(newTieredMergePolicy(random()));
        RandomIndexWriter iw = new RandomIndexWriter(random(), dir, iwc);

        Document doc = new Document();
        LuceneDocument parseDoc = new LuceneDocument();
        addFields(parseDoc, doc, "a b");
        indexDoc(parseDoc, doc, iw);

        iw.forceMerge(1);
        DirectoryReader reader = iw.getReader();
        IndexSearcher searcher = newSearcher(reader);
        iw.close();

        // Unnatural circumstance - testing we fail if we were to use the new analyzer on old index
        Query oldWildcardFieldQuery = wildcardFieldType.fieldType().wildcardQuery("a b", null, null);
        TopDocs oldWildcardFieldTopDocs = searcher.search(oldWildcardFieldQuery, 10, Sort.INDEXORDER);
        assertThat(oldWildcardFieldTopDocs.totalHits.value(), equalTo(0L));

        // Natural circumstance test we revert to the old analyzer for old indices
        Query wildcardFieldQuery = wildcardFieldType79.fieldType().wildcardQuery("a b", null, null);
        TopDocs wildcardFieldTopDocs = searcher.search(wildcardFieldQuery, 10, Sort.INDEXORDER);
        assertThat(wildcardFieldTopDocs.totalHits.value(), equalTo(1L));

        reader.close();
        dir.close();
    }

    // Test long query strings don't cause exceptions
    /** With a request breaker in the context, the pattern is built step by step on it before any approximation is made. */
    public void testRegexpQueryIsChargedToTheBreaker() {
        // A mock context, because the field type reads only the breaker from it before the pattern trips.
        SearchExecutionContext context = mock(SearchExecutionContext.class);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        when(context.getCircuitBreaker()).thenReturn(breaker);
        expectThrows(
            CircuitBreakingException.class,
            () -> wildcardFieldType.fieldType().regexpQuery("x?{500}{2}", RegExp.ALL, 0, 20000, null, context)
        );
        assertEquals(0L, breaker.getUsed());
    }

    public void testTooBigQueryField() throws IOException {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = newIndexWriterConfig(WildcardFieldMapper.WILDCARD_ANALYZER_7_10);
        iwc.setMergePolicy(newTieredMergePolicy(random()));
        RandomIndexWriter iw = new RandomIndexWriter(random(), dir, iwc);

        // Create a string that is too large and will not be indexed
        String docContent = randomABString(10);
        Document doc = new Document();
        LuceneDocument parseDoc = new LuceneDocument();
        addFields(parseDoc, doc, docContent);
        indexDoc(parseDoc, doc, iw);

        iw.forceMerge(1);
        DirectoryReader reader = iw.getReader();
        IndexSearcher searcher = newSearcher(reader);
        iw.close();

        // Test wildcard query
        String queryString = randomABString((IndexSearcher.getMaxClauseCount() * 2) + 1);
        Query wildcardFieldQuery = wildcardFieldType.fieldType().wildcardQuery(queryString, null, null);
        TopDocs wildcardFieldTopDocs = searcher.search(wildcardFieldQuery, 10, Sort.INDEXORDER);
        assertThat(wildcardFieldTopDocs.totalHits.value(), equalTo(0L));

        // Test regexp query
        wildcardFieldQuery = wildcardFieldType.fieldType().regexpQuery(queryString, RegExp.ALL, 0, 20000, null, MOCK_CONTEXT);
        wildcardFieldTopDocs = searcher.search(wildcardFieldQuery, 10, Sort.INDEXORDER);
        assertThat(wildcardFieldTopDocs.totalHits.value(), equalTo(0L));

        reader.close();
        dir.close();
    }

    public void testTermAndPrefixQueryIgnoreWildcardSyntax() throws IOException {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = newIndexWriterConfig(WildcardFieldMapper.WILDCARD_ANALYZER_7_10);
        iwc.setMergePolicy(newTieredMergePolicy(random()));
        RandomIndexWriter iw = new RandomIndexWriter(random(), dir, iwc);

        Document doc = new Document();
        LuceneDocument parseDoc = new LuceneDocument();
        addFields(parseDoc, doc, "f*oo?");
        indexDoc(parseDoc, doc, iw);

        iw.forceMerge(1);
        DirectoryReader reader = iw.getReader();
        IndexSearcher searcher = newSearcher(reader);
        iw.close();

        expectTermMatch(searcher, "f*oo*", 0);
        expectTermMatch(searcher, "f*oo?", 1);
        expectTermMatch(searcher, "*oo?", 0);

        expectPrefixMatch(searcher, "f*o", 1);
        expectPrefixMatch(searcher, "f*oo?", 1);
        expectPrefixMatch(searcher, "f??o", 0);

        reader.close();
        dir.close();
    }

    public void testCaseInsensitiveTermQueryOnEmptyString() throws IOException {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = newIndexWriterConfig(WildcardFieldMapper.WILDCARD_ANALYZER_7_10);
        iwc.setMergePolicy(newTieredMergePolicy(random()));
        RandomIndexWriter iw = new RandomIndexWriter(random(), dir, iwc);

        for (String value : List.of("", "a")) {
            Document doc = new Document();
            LuceneDocument parseDoc = new LuceneDocument();
            addFields(parseDoc, doc, value);
            indexDoc(parseDoc, doc, iw);
        }

        iw.forceMerge(1);
        DirectoryReader reader = iw.getReader();
        IndexSearcher searcher = newSearcher(reader);
        iw.close();

        expectTermMatch(searcher, "", 1);
        Query q = wildcardFieldType.fieldType().termQueryCaseInsensitive("", MOCK_CONTEXT);
        assertThat(searcher.count(q), equalTo(1));

        reader.close();
        dir.close();
    }

    private void expectTermMatch(IndexSearcher searcher, String term, long count) throws IOException {
        Query q = wildcardFieldType.fieldType().termQuery(term, MOCK_CONTEXT);
        TopDocs td = searcher.search(q, 10, Sort.RELEVANCE);
        assertThat(td.totalHits.value(), equalTo(count));
    }

    private void expectPrefixMatch(IndexSearcher searcher, String term, long count) throws IOException {
        Query q = wildcardFieldType.fieldType().prefixQuery(term, null, MOCK_CONTEXT);
        TopDocs td = searcher.search(q, 10, Sort.RELEVANCE);
        assertThat(td.totalHits.value(), equalTo(count));
    }

    public void testSearchResultsVersusKeywordField() throws IOException {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = newIndexWriterConfig(WildcardFieldMapper.WILDCARD_ANALYZER_7_10);
        iwc.setMergePolicy(newTieredMergePolicy(random()));
        RandomIndexWriter iw = new RandomIndexWriter(random(), dir, iwc);

        int numDocs = 100;
        HashSet<String> values = new HashSet<>();
        for (int i = 0; i < numDocs; i++) {
            Document doc = new Document();
            LuceneDocument parseDoc = new LuceneDocument();
            String docContent = randomABString(1 + randomInt(MAX_FIELD_LENGTH - 1));
            if (values.contains(docContent) == false) {
                addFields(parseDoc, doc, docContent);
                values.add(docContent);
            }
            // Occasionally add a multi-value field
            if (randomBoolean()) {
                docContent = randomABString(1 + randomInt(MAX_FIELD_LENGTH - 1));
                if (values.contains(docContent) == false) {
                    addFields(parseDoc, doc, docContent);
                    values.add(docContent);
                }
            }
            indexDoc(parseDoc, doc, iw);

        }

        iw.forceMerge(1);
        DirectoryReader reader = iw.getReader();
        IndexSearcher searcher = newSearcher(reader);
        iw.close();

        int numSearches = 100;
        for (int i = 0; i < numSearches; i++) {

            Query wildcardFieldQuery = null;
            Query keywordFieldQuery = null;
            String pattern = null;
            switch (randomInt(4)) {
                case 0 -> {
                    pattern = getRandomWildcardPattern();
                    boolean caseInsensitive = randomBoolean();
                    wildcardFieldQuery = wildcardFieldType.fieldType().wildcardQuery(pattern, null, caseInsensitive, MOCK_CONTEXT);
                    keywordFieldQuery = keywordFieldType.fieldType().wildcardQuery(pattern, null, caseInsensitive, MOCK_CONTEXT);
                }
                case 1 -> {
                    pattern = getRandomRegexPattern(values);
                    int syntaxFlags = RegexpComplement.ALL;
                    int matchFlags = randomBoolean() ? 0 : RegExp.CASE_INSENSITIVE;
                    wildcardFieldQuery = wildcardFieldType.fieldType()
                        .regexpQuery(pattern, syntaxFlags, matchFlags, 20000, null, MOCK_CONTEXT);
                    keywordFieldQuery = keywordFieldType.fieldType()
                        .regexpQuery(pattern, syntaxFlags, matchFlags, 20000, null, MOCK_CONTEXT);
                }
                case 2 -> {
                    pattern = randomABString(5);
                    boolean caseInsensitivePrefix = randomBoolean();
                    wildcardFieldQuery = wildcardFieldType.fieldType().prefixQuery(pattern, null, caseInsensitivePrefix, MOCK_CONTEXT);
                    keywordFieldQuery = keywordFieldType.fieldType().prefixQuery(pattern, null, caseInsensitivePrefix, MOCK_CONTEXT);
                }
                case 3 -> {
                    int edits = randomInt(2);
                    int prefixLength = randomInt(4);
                    pattern = getRandomFuzzyPattern(values, edits, prefixLength);
                    Fuzziness fuzziness = switch (edits) {
                        case 0 -> Fuzziness.ZERO;
                        case 1 -> Fuzziness.ONE;
                        case 2 -> Fuzziness.TWO;
                        default -> Fuzziness.AUTO;
                    };
                    // Prefix length shouldn't be longer than selected search string
                    // BUT keyword field has a bug with prefix length when equal - see https://github.com/elastic/elasticsearch/issues/55790
                    // so we opt for one less
                    prefixLength = Math.min(pattern.length() - 1, prefixLength);
                    boolean transpositions = randomBoolean();
                    wildcardFieldQuery = wildcardFieldType.fieldType()
                        .fuzzyQuery(pattern, fuzziness, prefixLength, 50, transpositions, MOCK_CONTEXT);
                    keywordFieldQuery = keywordFieldType.fieldType()
                        .fuzzyQuery(pattern, fuzziness, prefixLength, 50, transpositions, MOCK_CONTEXT);
                }
                case 4 -> {
                    TermRangeQuery trq = getRandomRange(values);
                    wildcardFieldQuery = wildcardFieldType.fieldType()
                        .rangeQuery(
                            trq.getLowerTerm(),
                            trq.getUpperTerm(),
                            trq.includesLower(),
                            trq.includesUpper(),
                            null,
                            null,
                            null,
                            MOCK_CONTEXT
                        );
                    keywordFieldQuery = keywordFieldType.fieldType()
                        .rangeQuery(
                            trq.getLowerTerm(),
                            trq.getUpperTerm(),
                            trq.includesLower(),
                            trq.includesUpper(),
                            null,
                            null,
                            null,
                            MOCK_CONTEXT
                        );
                }
            }
            TopDocs kwTopDocs = searcher.search(keywordFieldQuery, values.size() + 1, Sort.RELEVANCE);
            TopDocs wildcardFieldTopDocs = searcher.search(wildcardFieldQuery, values.size() + 1, Sort.RELEVANCE);
            assertThat(
                keywordFieldQuery + "\n" + wildcardFieldQuery,
                wildcardFieldTopDocs.totalHits.value(),
                equalTo(kwTopDocs.totalHits.value())
            );

            HashSet<Integer> expectedDocs = new HashSet<>();
            for (ScoreDoc topDoc : kwTopDocs.scoreDocs) {
                expectedDocs.add(topDoc.doc);
            }
            for (ScoreDoc wcTopDoc : wildcardFieldTopDocs.scoreDocs) {
                assertTrue(expectedDocs.remove(wcTopDoc.doc));
            }
            assertThat(expectedDocs.size(), equalTo(0));
        }

        // Test keyword and wildcard sort operations are also equivalent
        SearchExecutionContext searchExecutionContext = createMockContext();

        FieldSortBuilder wildcardSortBuilder = new FieldSortBuilder(WILDCARD_FIELD_NAME);
        SortField wildcardSortField = wildcardSortBuilder.build(searchExecutionContext).field();
        ScoreDoc[] wildcardHits = searcher.search(Queries.ALL_DOCS_INSTANCE, numDocs, new Sort(wildcardSortField)).scoreDocs;

        FieldSortBuilder keywordSortBuilder = new FieldSortBuilder(KEYWORD_FIELD_NAME);
        SortField keywordSortField = keywordSortBuilder.build(searchExecutionContext).field();
        ScoreDoc[] keywordHits = searcher.search(Queries.ALL_DOCS_INSTANCE, numDocs, new Sort(keywordSortField)).scoreDocs;

        assertThat(wildcardHits.length, equalTo(keywordHits.length));
        for (int i = 0; i < wildcardHits.length; i++) {
            assertThat(wildcardHits[i].doc, equalTo(keywordHits[i].doc));
        }

        reader.close();
        dir.close();
    }

    /**
     * Characters whose case folding differs from their lowercasing, e.g. a stored {@code ISPARTA} lowercases to {@code isparta}
     * but is matched case-insensitively by {@code ısparta} (dotless i). The ngram approximation must not drop such documents
     * before verification sees them.
     */
    public void testCaseInsensitiveQueriesFindCaseFoldingVariants() throws IOException {
        // Look-alike characters are escaped so that it is clear which one each value uses
        String dotlessI = "\u0131sparta";
        String microSign = "10 \u00B5s";
        String greekMu = "10 \u03BCs";
        String lowerGreek = "\u03BF\u03B4\u03C5\u03C3\u03C3\u03B5\u03C5\u03C2"; // ends in final sigma
        String upperGreek = "\u039F\u0394\u03A5\u03A3\u03A3\u0395\u03A5\u03A3";
        String longS = "\u017Ftra\u00DFe";
        String kelvinSign = "\u212Aelvin";
        List<String> values = List.of("ISPARTA", dotlessI, microSign, greekMu, lowerGreek, upperGreek, longS, "STRASSE", kelvinSign);
        withIndex(values, randomBoolean(), (searcher, wc) -> {
            for (String query : List.of(dotlessI, "ISPARTA", greekMu, microSign, upperGreek, lowerGreek, "stra\u00DFe", "kelvin")) {
                for (Query[] queries : caseInsensitiveQueries(wc, query)) {
                    assertSameHits(searcher, queries[0], queries[1]);
                }
            }
            // The cases from the original report, where the wildcard field used to find only one of the two documents
            assertThat(searcher.count(wc.termQueryCaseInsensitive(dotlessI, MOCK_CONTEXT)), equalTo(2));
            assertThat(searcher.count(wc.termQueryCaseInsensitive(greekMu, MOCK_CONTEXT)), equalTo(2));
            assertThat(searcher.count(wc.termQueryCaseInsensitive(upperGreek, MOCK_CONTEXT)), equalTo(2));
            assertThat(searcher.count(wc.termQueryCaseInsensitive("stra\u00DFe", MOCK_CONTEXT)), equalTo(1));
            assertThat(searcher.count(wc.termQueryCaseInsensitive("kelvin", MOCK_CONTEXT)), equalTo(1));
        });
    }

    /**
     * Some ngrams have more case variants that are indexed differently than are worth looking up, e.g. {@code тот} has 18 with
     * Cyrillic small letter te having three. Over the limit an ngram is left unconstrained, and the query must still check every
     * candidate against its stored value rather than match every document with a value.
     */
    public void testCaseInsensitiveNgramOverFormsLimitIsLeftToVerification() throws IOException {
        WildcardFieldMapper.WildcardFieldType ft = wildcardFieldType.fieldType();
        String pattern = "*\u0442\u043E\u0442*";

        Query withinLimit = ft.wildcardQuery(pattern, null, true, MOCK_CONTEXT);
        List<Query> termSets = new ArrayList<>();
        ((BinaryDvConfirmedQuery) withinLimit).getApproximationQuery().visit(new QueryVisitor() {
            @Override
            public void consumeTermsMatching(Query query, String field, Supplier<ByteRunnable> automaton) {
                termSets.add(query);
            }

            @Override
            public QueryVisitor getSubVisitor(Occur occur, Query parent) {
                return this;
            }
        });
        assertThat(termSets.size(), equalTo(1));
        assertThat(((TermInSetQuery) termSets.get(0)).getTermsCount(), equalTo(18L));

        Query overLimit = ft.buildWildcardQuery(pattern, ft.new CaseInsensitiveNgrams(16), MOCK_CONTEXT);
        assertThat(formatQuery(overLimit), overLimit, instanceOf(BinaryDvConfirmedQuery.class));
        assertThat(
            getSimplifiedApproximationQuery(((BinaryDvConfirmedQuery) overLimit).getApproximationQuery()),
            instanceOf(MatchAllDocsQuery.class)
        );

        List<String> values = List.of("\u0442\u043E\u0442", "\u0422\u041E\u0422", "\u1C84\u1C82\u1C85", "\u043A\u043E\u0442", "x");
        withIndex(values, false, (searcher, wc) -> {
            Query keywordQuery = keywordFieldType.fieldType().wildcardQuery(pattern, null, true, MOCK_CONTEXT);
            assertSameHits(searcher, keywordQuery, overLimit);
            assertSameHits(searcher, keywordQuery, withinLimit);
            assertThat(searcher.count(overLimit), equalTo(3));
        });
    }

    /**
     * {@link WildcardFieldMapper#MAX_CASE_INSENSITIVE_NGRAM_FORMS} is a safety net that should never leave an ngram unconstrained
     * with Lucene's current case folding. If this fails, a character has gained case variants, and the limit needs revisiting.
     */
    public void testCaseInsensitiveNgramFormsStayWithinLimit() {
        for (WildcardFieldMapper mapper : List.of(wildcardFieldType, wildcardFieldType79)) {
            int maxFormsPerChar = 1;
            for (int codePoint : CaseVariantCodePoints.WITH_VARIANTS) {
                maxFormsPerChar = Math.max(maxFormsPerChar, mapper.fieldType().caseVariantForms(codePoint).size());
            }
            long maxFormsPerNgram = (long) Math.pow(maxFormsPerChar, WildcardFieldMapper.NGRAM_SIZE);
            assertThat(maxFormsPerNgram, lessThanOrEqualTo((long) WildcardFieldMapper.MAX_CASE_INSENSITIVE_NGRAM_FORMS));
        }
    }

    /**
     * Case-insensitive queries expand each character into the forms the index would store it under, which assumes that index
     * analysis normalizes each character on its own. Check that it does, for every character and both index analyzers.
     */
    public void testCaseVariantFormsMatchIndexAnalysis() throws IOException {
        for (WildcardFieldMapper mapper : List.of(wildcardFieldType, wildcardFieldType79)) {
            WildcardFieldMapper.WildcardFieldType ft = mapper.fieldType();
            Analyzer analyzer = mapper == wildcardFieldType
                ? WildcardFieldMapper.WILDCARD_ANALYZER_7_10
                : WildcardFieldMapper.WILDCARD_ANALYZER_7_9;
            for (int codePoint = 0; codePoint <= Character.MAX_CODE_POINT; codePoint++) {
                if (Character.getType(codePoint) == Character.SURROGATE) {
                    continue;
                }
                String character = Character.toString(codePoint);
                assertThat(analyze(analyzer, character.repeat(3)), equalTo(ft.normalizeFragment(character).repeat(3)));
            }
            for (int i = 0; i < 1000; i++) {
                int[] codePoints = new int[3];
                StringBuilder expected = new StringBuilder();
                for (int c = 0; c < codePoints.length; c++) {
                    do {
                        codePoints[c] = between(0, Character.MAX_CODE_POINT);
                    } while (Character.getType(codePoints[c]) == Character.SURROGATE);
                    expected.append(ft.normalizeFragment(Character.toString(codePoints[c])));
                }
                assertThat(analyze(analyzer, new String(codePoints, 0, 3)), equalTo(expected.toString()));
            }
        }
    }

    /** Analyzes a three-character string, which index analysis turns into exactly one ngram. */
    private static String analyze(Analyzer analyzer, String text) throws IOException {
        try (TokenStream tokens = analyzer.tokenStream(WILDCARD_FIELD_NAME, text)) {
            CharTermAttribute term = tokens.addAttribute(CharTermAttribute.class);
            tokens.reset();
            assertThat(text, tokens.incrementToken(), equalTo(true));
            String ngram = term.toString();
            assertThat(text, tokens.incrementToken(), equalTo(false));
            tokens.end();
            return ngram;
        }
    }

    /**
     * A case-insensitive query looks each ngram up with a single clause however many forms it has, so it must not count more
     * clauses towards the boolean clause limit than the same query run case-sensitively. Long regexp literals are one worst case,
     * as nothing caps how many ngrams a literal is broken into. A union of alternatives that differ only in case is another, as
     * nothing caps how many alternatives a union keeps either: lowercasing merges them when case-sensitive, so case-insensitive
     * approximation must merge them too rather than keep a branch for each.
     */
    public void testCaseInsensitiveQueryDoesNotAddClauses() {
        List<Integer> alphabet = new ArrayList<>(List.of((int) 'a', (int) 'b', (int) 's', (int) 'S', (int) ' '));
        for (int codePoint : randomSubsetOf(3, CaseVariantCodePoints.LOWERCASE_DIFFERENTLY)) {
            alphabet.addAll(caseVariants(codePoint));
        }
        assertCaseInsensitiveDoesNotAddClauses(".*\"" + randomString(alphabet, 200) + "\".*");

        // Dotted capital I and the Kelvin sign lowercase like i and k, but are case variants of them in one direction only
        List<Integer> unionAlphabet = List.of((int) 'a', (int) 'b', (int) 's', (int) 'i', 0x0130, (int) 'k', 0x212A, (int) ' ');
        String word = randomString(unionAlphabet, 30);
        List<String> alternatives = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            alternatives.add("\"" + randomVariantLowercasingTheSame(word) + "\"");
        }
        assertCaseInsensitiveDoesNotAddClauses("(" + String.join("|", alternatives) + ")");

        // A class of more characters than are worth looking up stays a single unconstrained clause, however many distinct
        // characters its case variants come down to
        assertCaseInsensitiveDoesNotAddClauses("[AaBbCcDdEeFf]");
    }

    /** Replaces characters with case variants that lowercase to the same character, e.g. {@code i} with {@code I} or {@code İ}. */
    private static String randomVariantLowercasingTheSame(String text) {
        StringBuilder variant = new StringBuilder();
        text.codePoints().forEach(codePoint -> {
            List<Integer> sameLowercase = caseVariants(codePoint).stream()
                .filter(v -> Character.toLowerCase(v) == Character.toLowerCase(codePoint))
                .toList();
            variant.appendCodePoint(randomFrom(sameLowercase));
        });
        return variant.toString();
    }

    private void assertCaseInsensitiveDoesNotAddClauses(String regexp) {
        MappedFieldType wc = wildcardFieldType.fieldType();
        Query caseSensitive = wc.regexpQuery(regexp, RegExp.ALL, 0, 20000, null, MOCK_CONTEXT);
        Query caseInsensitive = wc.regexpQuery(regexp, RegExp.ALL, RegExp.CASE_INSENSITIVE, 20000, null, MOCK_CONTEXT);
        int caseSensitiveClauses = countClauses(((BinaryDvConfirmedQuery) caseSensitive).getApproximationQuery());
        int caseInsensitiveClauses = countClauses(((BinaryDvConfirmedQuery) caseInsensitive).getApproximationQuery());
        assertThat(regexp, caseSensitiveClauses, greaterThan(0));
        assertThat(regexp, caseInsensitiveClauses, lessThanOrEqualTo(caseSensitiveClauses));
    }

    /** Counts clauses the way the boolean clause limit does, see {@code MaxClauseCountQueryVisitor}. */
    private static int countClauses(Query query) {
        int[] count = new int[1];
        query.visit(new QueryVisitor() {
            @Override
            public void visitLeaf(Query q) {
                count[0]++;
            }

            @Override
            public void consumeTerms(Query q, Term... terms) {
                count[0] += terms.length;
            }

            @Override
            public void consumeTermsMatching(Query q, String field, Supplier<ByteRunnable> automaton) {
                count[0]++;
            }

            @Override
            public QueryVisitor getSubVisitor(Occur occur, Query parent) {
                return this;
            }
        });
        return count[0];
    }

    /**
     * Compares case-insensitive queries on the wildcard and keyword fields over text built from characters whose case variants,
     * according to Lucene, do not all lowercase to the same character. Those characters are found by asking Lucene rather than
     * listed here, so that the test keeps covering whatever Lucene's case folding does.
     */
    public void testCaseInsensitiveSearchResultsVersusKeywordFieldWithUnicode() throws IOException {
        List<Integer> foldingCodePoints = randomSubsetOf(between(2, 6), CaseVariantCodePoints.LOWERCASE_DIFFERENTLY);
        List<Integer> alphabet = new ArrayList<>();
        for (int codePoint : foldingCodePoints) {
            alphabet.addAll(caseVariants(codePoint));
        }
        alphabet.addAll(List.of((int) 'a', (int) 'B', (int) ' '));

        List<String> values = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            values.add(randomString(alphabet, between(1, 8)));
        }
        withIndex(values, randomBoolean(), (searcher, wc) -> {
            for (int i = 0; i < 100; i++) {
                String query = randomCaseVariant(randomFrom(values));
                for (Query[] queries : caseInsensitiveQueries(wc, query)) {
                    assertSameHits(searcher, queries[0], queries[1]);
                }
            }
        });
    }

    /**
     * A transposition changes two adjacent characters, so it can break two of the disjoint ngrams that the approximation of a
     * fuzzy query requires, when the characters are the last of one ngram and the first of the next.
     */
    public void testFuzzyTranspositionAcrossNgramBoundary() throws IOException {
        withIndex(List.of("acgeik", "acegik", "xxxxxx"), randomBoolean(), (searcher, wc) -> {
            MappedFieldType kw = keywordFieldType.fieldType();
            assertSameHits(
                searcher,
                kw.fuzzyQuery("acegik", Fuzziness.ONE, 0, 50, true, MOCK_CONTEXT),
                wc.fuzzyQuery("acegik", Fuzziness.ONE, 0, 50, true, MOCK_CONTEXT)
            );
        });
    }

    /**
     * Queries are an indexed value with two adjacent characters swapped, so the value is within one edit when transpositions are
     * allowed. A wide alphabet keeps the ngrams that a swap breaks from matching by chance elsewhere in the value, which would
     * hide a swap that breaks two of the ngrams the approximation requires.
     */
    public void testFuzzyTranspositionsVersusKeywordField() throws IOException {
        List<Integer> alphabet = "abcdefghijkl".codePoints().boxed().toList();
        List<String> values = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            values.add(randomString(alphabet, between(4, 12)));
        }
        withIndex(values, randomBoolean(), (searcher, wc) -> {
            MappedFieldType kw = keywordFieldType.fieldType();
            for (int i = 0; i < 100; i++) {
                String value = randomFrom(values);
                int prefixLength = between(0, 2);
                int swapAt = between(prefixLength, value.length() - 2);
                char[] chars = value.toCharArray();
                char swapped = chars[swapAt];
                chars[swapAt] = chars[swapAt + 1];
                chars[swapAt + 1] = swapped;
                String query = new String(chars);
                // Keep the keyword field from stopping at its maximum number of expansions, which the wildcard field does not have
                MultiTermQuery.RewriteMethod rewrite = MultiTermQuery.CONSTANT_SCORE_REWRITE;
                assertSameHits(
                    searcher,
                    kw.fuzzyQuery(query, Fuzziness.ONE, prefixLength, 50, true, MOCK_CONTEXT, rewrite),
                    wc.fuzzyQuery(query, Fuzziness.ONE, prefixLength, 50, true, MOCK_CONTEXT, rewrite)
                );
            }
        });
    }

    /**
     * {@code ~} is read as complement only with the complement flag, and as a literal tilde without it, as the keyword field
     * reads it. Each pattern has a complement match that the approximation must not lose.
     */
    public void testComplementSearchResultsVersusKeywordField() throws IOException {
<<<<<<< HEAD
=======
        int complementFlags = RegExp.ALL | RegExp.DEPRECATED_COMPLEMENT;
>>>>>>> 88844f8e813bf6973d20b82788258ab8bbdbddcf
        List<String> values = List.of("abc", "adc", "a~bc", "ABC", "foobarbaz", "fooxbaz", "foobaz");
        withIndex(values, randomBoolean(), (searcher, wc) -> {
            MappedFieldType kw = keywordFieldType.fieldType();
            for (String regexp : List.of("a~bc", "foo~(bar)baz", "@&~(foo.*)", "(x|~b)baz", "~(abc)")) {
<<<<<<< HEAD
                for (int syntaxFlags : new int[] { RegExp.ALL, RegexpComplement.ALL }) {
                    for (int matchFlags : new int[] { 0, RegExp.CASE_INSENSITIVE }) {
                        Query keywordQuery = kw.regexpQuery(regexp, syntaxFlags, matchFlags, 20000, null, MOCK_CONTEXT);
                        if (syntaxFlags == RegexpComplement.ALL) {
=======
                for (int syntaxFlags : new int[] { RegExp.ALL, complementFlags }) {
                    for (int matchFlags : new int[] { 0, RegExp.CASE_INSENSITIVE }) {
                        Query keywordQuery = kw.regexpQuery(regexp, syntaxFlags, matchFlags, 20000, null, MOCK_CONTEXT);
                        if (syntaxFlags == complementFlags) {
>>>>>>> 88844f8e813bf6973d20b82788258ab8bbdbddcf
                            assertThat(regexp, searcher.count(keywordQuery), greaterThan(0));
                        }
                        assertSameHits(searcher, keywordQuery, wc.regexpQuery(regexp, syntaxFlags, matchFlags, 20000, null, MOCK_CONTEXT));
                    }
                }
            }
        });
    }

    /**
     * Index analysis folds a supplementary character that is not a letter or digit into two characters, so ngrams and short
     * fragments containing one have a different length than the characters they are made of.
     */
    public void testSupplementaryNonLettersSearchResultsVersusKeywordField() throws IOException {
        List<Integer> alphabet = List.of((int) 'a', (int) 'B', (int) ' ', 0x1F600, 0x1F680);
        List<String> values = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            values.add(randomString(alphabet, between(1, 8)));
        }
        withIndex(values, randomBoolean(), (searcher, wc) -> {
            MappedFieldType kw = keywordFieldType.fieldType();
            for (int i = 0; i < 100; i++) {
                String text = randomFrom(values);
                String prefix = text.substring(0, text.offsetByCodePoints(0, between(1, text.codePointCount(0, text.length()))));
                assertSameHits(searcher, kw.termQuery(text, MOCK_CONTEXT), wc.termQuery(text, MOCK_CONTEXT));
                assertSameHits(
                    searcher,
                    kw.prefixQuery(prefix, null, false, MOCK_CONTEXT),
                    wc.prefixQuery(prefix, null, false, MOCK_CONTEXT)
                );
                assertSameHits(
                    searcher,
                    kw.wildcardQuery("*" + prefix + "*", null, false, MOCK_CONTEXT),
                    wc.wildcardQuery("*" + prefix + "*", null, false, MOCK_CONTEXT)
                );
                String regexp = ".*\"" + prefix + "\".*";
                assertSameHits(
                    searcher,
                    kw.regexpQuery(regexp, RegExp.ALL, 0, 20000, null, MOCK_CONTEXT),
                    wc.regexpQuery(regexp, RegExp.ALL, 0, 20000, null, MOCK_CONTEXT)
                );
                for (Query[] queries : caseInsensitiveQueries(wc, text)) {
                    assertSameHits(searcher, queries[0], queries[1]);
                }
            }
        });
    }

    /**
     * A fragment of supplementary non-letters is shorter than an ngram but folds to the length of one, and is only the start of
     * the ngrams indexed at its position, so it must still constrain the query without being looked up as a whole ngram.
     */
    public void testSupplementaryNonLetterFragmentsSearchResultsVersusKeywordField() throws IOException {
        String grin = new String(Character.toChars(0x1F600));
        String rocket = new String(Character.toChars(0x1F680));
        List<String> values = List.of(
            "a" + grin + rocket + "b",
            grin + rocket,
            grin + rocket + "a",
            rocket + grin + "a",
            grin + "a",
            "a" + grin,
            "ab",
            "a b",
            "b"
        );
        withIndex(values, false, (searcher, wc) -> {
            MappedFieldType kw = keywordFieldType.fieldType();
            for (boolean caseInsensitive : new boolean[] { false, true }) {
                String wildcard = "*" + grin + rocket + "*";
                assertSameHits(
                    searcher,
                    kw.wildcardQuery(wildcard, null, caseInsensitive, MOCK_CONTEXT),
                    wc.wildcardQuery(wildcard, null, caseInsensitive, MOCK_CONTEXT)
                );
                assertSameHits(
                    searcher,
                    kw.prefixQuery(grin + rocket, null, caseInsensitive, MOCK_CONTEXT),
                    wc.prefixQuery(grin + rocket, null, caseInsensitive, MOCK_CONTEXT)
                );
                int flags = caseInsensitive ? RegExp.CASE_INSENSITIVE : 0;
                String regexp = ".*\"" + grin + rocket + "\".*";
                assertSameHits(
                    searcher,
                    kw.regexpQuery(regexp, RegExp.ALL, flags, 20000, null, MOCK_CONTEXT),
                    wc.regexpQuery(regexp, RegExp.ALL, flags, 20000, null, MOCK_CONTEXT)
                );
            }
            for (int prefixLength = 0; prefixLength <= 3; prefixLength++) {
                String fuzzy = grin + rocket + "a";
                assertSameHits(
                    searcher,
                    kw.fuzzyQuery(fuzzy, Fuzziness.ONE, prefixLength, 50, true, MOCK_CONTEXT),
                    wc.fuzzyQuery(fuzzy, Fuzziness.ONE, prefixLength, 50, true, MOCK_CONTEXT)
                );
            }
        });
    }

    /** Folding makes an ngram with a supplementary non-letter longer than an ngram, but it is still looked up as a whole term. */
    public void testNgramWithSupplementaryNonLetterIsLookedUpAsTerm() {
        String grin = new String(Character.toChars(0x1F600));
        String folded = WildcardFieldMapper.PunctuationFoldingFilter.normalize("ab" + grin);
        assertThat(folded.codePointCount(0, folded.length()), equalTo(4));
        MappedFieldType wc = wildcardFieldType.fieldType();
        List<Query> queries = List.of(
            wc.wildcardQuery("*ab" + grin + "*", null, false, MOCK_CONTEXT),
            wc.wildcardQuery("*ab" + grin + "*", null, true, MOCK_CONTEXT),
            wc.regexpQuery(".*\"ab" + grin + "\".*", RegExp.ALL, 0, 20000, null, MOCK_CONTEXT),
            wc.regexpQuery(".*\"ab" + grin + "\".*", RegExp.ALL, RegExp.CASE_INSENSITIVE, 20000, null, MOCK_CONTEXT)
        );
        for (Query query : queries) {
            List<Query> leaves = new ArrayList<>();
            collectLeaves(((BinaryDvConfirmedQuery) query).getApproximationQuery(), leaves);
            assertThat(query.toString(), leaves, hasItem(new TermQuery(new Term(WILDCARD_FIELD_NAME, folded))));
            assertThat(query.toString(), leaves.stream().anyMatch(leaf -> leaf instanceof PrefixQuery), equalTo(false));
        }
    }

    private static void collectLeaves(Query query, List<Query> leaves) {
        if (query instanceof BooleanQuery booleanQuery) {
            booleanQuery.clauses().forEach(clause -> collectLeaves(clause.query(), leaves));
        } else if (query instanceof ConstantScoreQuery constantScoreQuery) {
            collectLeaves(constantScoreQuery.getQuery(), leaves);
        } else {
            leaves.add(query);
        }
    }

    /** Pairs of keyword and wildcard field queries, of each case-insensitive query type, built from the given text. */
    private List<Query[]> caseInsensitiveQueries(MappedFieldType wc, String text) {
        int[] codePoints = text.codePoints().toArray();
        String prefix = new String(codePoints, 0, between(1, codePoints.length));
        StringBuilder wildcard = new StringBuilder();
        StringBuilder regexp = new StringBuilder();
        // Keep at least one literal character: patterns of only wildcards are matched without verification, a separate issue
        int alwaysLiteral = between(0, codePoints.length - 1);
        for (int i = 0; i < codePoints.length; i++) {
            int codePoint = codePoints[i];
            // Leave most characters as they are, and replace the others with a single- or multi-character wildcard
            if (i == alwaysLiteral || rarely() == false) {
                wildcard.appendCodePoint(codePoint);
                appendRegexpLiteral(regexp, codePoint);
            } else if (randomBoolean()) {
                wildcard.append('?');
                regexp.append('.');
            } else {
                wildcard.append('*');
                regexp.append(".*");
            }
        }
        MappedFieldType kw = keywordFieldType.fieldType();
        return List.of(
            new Query[] { kw.termQueryCaseInsensitive(text, MOCK_CONTEXT), wc.termQueryCaseInsensitive(text, MOCK_CONTEXT) },
            new Query[] { kw.prefixQuery(prefix, null, true, MOCK_CONTEXT), wc.prefixQuery(prefix, null, true, MOCK_CONTEXT) },
            new Query[] {
                kw.wildcardQuery(wildcard.toString(), null, true, MOCK_CONTEXT),
                wc.wildcardQuery(wildcard.toString(), null, true, MOCK_CONTEXT) },
            new Query[] {
                kw.regexpQuery(regexp.toString(), RegExp.ALL, RegExp.CASE_INSENSITIVE, 20000, null, MOCK_CONTEXT),
                wc.regexpQuery(regexp.toString(), RegExp.ALL, RegExp.CASE_INSENSITIVE, 20000, null, MOCK_CONTEXT) }
        );
    }

    /**
     * Appends a character to a regexp in one of the forms Lucene parses differently: quoted, bare, as a single-character class,
     * which case-insensitive parsing expands into a class of the character's case variants, or as a union with one of its case
     * variants.
     */
    private static void appendRegexpLiteral(StringBuilder regexp, int codePoint) {
        if (Character.isLetterOrDigit(codePoint) == false) {
            regexp.append('"').appendCodePoint(codePoint).append('"');
            return;
        }
        switch (between(0, 3)) {
            case 0 -> regexp.append('"').appendCodePoint(codePoint).append('"');
            case 1 -> regexp.appendCodePoint(codePoint);
            case 2 -> regexp.append('[').appendCodePoint(codePoint).append(']');
            case 3 -> regexp.append("(\"")
                .appendCodePoint(codePoint)
                .append("\"|\"")
                .appendCodePoint(randomFrom(caseVariants(codePoint)))
                .append("\")");
            default -> throw new AssertionError();
        }
    }

    /**
     * Indexes the values into a wildcard field and a keyword field, using either the current index analysis or the one of
     * indices created before 7.10, and passes the matching wildcard field type to the test.
     */
    private void withIndex(
        List<String> values,
        boolean preV710Analysis,
        CheckedBiConsumer<IndexSearcher, MappedFieldType, IOException> test
    ) throws IOException {
        try (Directory dir = newDirectory()) {
            IndexWriterConfig iwc = newIndexWriterConfig(
                preV710Analysis ? WildcardFieldMapper.WILDCARD_ANALYZER_7_9 : WildcardFieldMapper.WILDCARD_ANALYZER_7_10
            );
            iwc.setMergePolicy(newTieredMergePolicy(random()));
            try (RandomIndexWriter iw = new RandomIndexWriter(random(), dir, iwc)) {
                for (String value : new HashSet<>(values)) {
                    indexDoc(iw, value);
                }
                try (DirectoryReader reader = iw.getReader()) {
                    MappedFieldType wc = preV710Analysis ? wildcardFieldType79.fieldType() : wildcardFieldType.fieldType();
                    test.accept(newSearcher(reader), wc);
                }
            }
        }
    }

    private void assertSameHits(IndexSearcher searcher, Query keywordFieldQuery, Query wildcardFieldQuery) throws IOException {
        HashSet<Integer> expected = new HashSet<>();
        for (ScoreDoc hit : searcher.search(keywordFieldQuery, 1000).scoreDocs) {
            expected.add(hit.doc);
        }
        HashSet<Integer> actual = new HashSet<>();
        for (ScoreDoc hit : searcher.search(wildcardFieldQuery, 1000).scoreDocs) {
            actual.add(hit.doc);
        }
        assertThat(keywordFieldQuery + "\n" + wildcardFieldQuery, actual, equalTo(expected));
    }

    /** Scans every code point once, the first time a test needs the result. */
    private static final class CaseVariantCodePoints {
        /** Characters that Lucene matches case-insensitively with at least one other character. */
        static final List<Integer> WITH_VARIANTS;
        /** Characters whose case variants, according to Lucene, do not all lowercase to the same character. */
        static final List<Integer> LOWERCASE_DIFFERENTLY;

        static {
            List<Integer> withVariants = new ArrayList<>();
            List<Integer> lowercaseDifferently = new ArrayList<>();
            for (int codePoint = 0; codePoint <= Character.MAX_CODE_POINT; codePoint++) {
                if (Character.getType(codePoint) == Character.SURROGATE) {
                    continue;
                }
                List<Integer> variants = caseVariants(codePoint);
                if (variants.size() > 1) {
                    withVariants.add(codePoint);
                    if (variants.stream().map(Character::toLowerCase).distinct().count() > 1) {
                        lowercaseDifferently.add(codePoint);
                    }
                }
            }
            WITH_VARIANTS = List.copyOf(withVariants);
            LOWERCASE_DIFFERENTLY = List.copyOf(lowercaseDifferently);
        }
    }

    /**
     * The characters Lucene matches case-insensitively for the given one, including itself. Enumerated here rather than by the
     * wildcard field's own code so that the inputs these tests generate do not depend on the code under test.
     */
    private static List<Integer> caseVariants(int codePoint) {
        List<Integer> variants = new ArrayList<>();
        FiniteStringsIterator iterator = new FiniteStringsIterator(Automata.makeCaseInsensitiveChar(codePoint));
        for (IntsRef variant = iterator.next(); variant != null; variant = iterator.next()) {
            variants.add(variant.ints[variant.offset]);
        }
        return variants;
    }

    private static String randomCaseVariant(String text) {
        StringBuilder variant = new StringBuilder();
        text.codePoints().forEach(codePoint -> variant.appendCodePoint(randomFrom(caseVariants(codePoint))));
        return variant.toString();
    }

    private static String randomString(List<Integer> alphabet, int length) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < length; i++) {
            sb.appendCodePoint(randomFrom(alphabet));
        }
        return sb.toString();
    }

    private void indexDoc(RandomIndexWriter iw, String value) throws IOException {
        Document doc = new Document();
        LuceneDocument parseDoc = new LuceneDocument();
        addFields(parseDoc, doc, value);
        indexDoc(parseDoc, doc, iw);
    }

    public void testRangeQueryVersusKeywordField() throws IOException {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = newIndexWriterConfig(WildcardFieldMapper.WILDCARD_ANALYZER_7_10);
        iwc.setMergePolicy(newTieredMergePolicy(random()));
        RandomIndexWriter iw = new RandomIndexWriter(random(), dir, iwc);

        // Tests for acceleration strategy based on long common prefix
        indexDoc(iw, "C:\\Program Files\\a.txt");
        indexDoc(iw, "C:\\Program Files\\n.txt");
        indexDoc(iw, "C:\\Program Files\\z.txt");

        // Tests for acceleration strategy based on no common prefix
        indexDoc(iw, "a.txt");
        indexDoc(iw, "n.txt");
        indexDoc(iw, "z.txt");
        indexDoc(iw, "A.txt");
        indexDoc(iw, "N.txt");
        indexDoc(iw, "^.txt");
        indexDoc(iw, "Z.txt");

        iw.forceMerge(1);
        DirectoryReader reader = iw.getReader();
        IndexSearcher searcher = newSearcher(reader);
        iw.close();

        String[][] rangeTests = {
            { "C:\\Program Files\\a", "C:\\Program Files\\z" },
            { "C:\\Program Files\\a", "C:\\Program Files\\n" },
            { null, "C:\\Program Files\\z" },
            { "C:\\Program Files\\a", null },

            { "a.txt", "z.txt" },
            { "a.txt", "n.txt" },
            { null, "z.txt" },
            { "a.txt", null },
            { "A.txt", "z.txt" } };

        for (String[] bounds : rangeTests) {
            BytesRef lower = bounds[0] == null ? null : new BytesRef(bounds[0]);
            BytesRef upper = bounds[1] == null ? null : new BytesRef(bounds[1]);
            TermRangeQuery trq = new TermRangeQuery(WILDCARD_FIELD_NAME, lower, upper, randomBoolean(), randomBoolean());
            Query wildcardFieldQuery = wildcardFieldType.fieldType()
                .rangeQuery(
                    trq.getLowerTerm(),
                    trq.getUpperTerm(),
                    trq.includesLower(),
                    trq.includesUpper(),
                    null,
                    null,
                    null,
                    MOCK_CONTEXT
                );
            Query keywordFieldQuery = keywordFieldType.fieldType()
                .rangeQuery(
                    trq.getLowerTerm(),
                    trq.getUpperTerm(),
                    trq.includesLower(),
                    trq.includesUpper(),
                    null,
                    null,
                    null,
                    MOCK_CONTEXT
                );

            TopDocs kwTopDocs = searcher.search(keywordFieldQuery, 10, Sort.RELEVANCE);
            TopDocs wildcardFieldTopDocs = searcher.search(wildcardFieldQuery, 10, Sort.RELEVANCE);
            assertThat(wildcardFieldTopDocs.totalHits.value(), equalTo(kwTopDocs.totalHits.value()));

            HashSet<Integer> expectedDocs = new HashSet<>();
            for (ScoreDoc topDoc : kwTopDocs.scoreDocs) {
                expectedDocs.add(topDoc.doc);
            }
            for (ScoreDoc wcTopDoc : wildcardFieldTopDocs.scoreDocs) {
                assertTrue(expectedDocs.remove(wcTopDoc.doc));
            }
            assertThat(expectedDocs.size(), equalTo(0));

        }
        reader.close();
        dir.close();
    }

    public void testRegexAcceleration() throws IOException, ParseException {
        // All these expressions should rewrite to a match all with no verification step required at all
        String superfastRegexes[] = { ".*", "(foo|bar|.*)", "@" };
        for (String regex : superfastRegexes) {
            Query wildcardFieldQuery = wildcardFieldType.fieldType().regexpQuery(regex, RegExp.ALL, 0, 20000, null, MOCK_CONTEXT);
            assertTrue(regex + "should have been accelerated", wildcardFieldQuery instanceof FieldExistsQuery);
        }
        String matchNoDocsRegexes[] = { "" };
        for (String regex : matchNoDocsRegexes) {
            Query wildcardFieldQuery = wildcardFieldType.fieldType().regexpQuery(regex, RegExp.ALL, 0, 20000, null, MOCK_CONTEXT);
            assertTrue(wildcardFieldQuery instanceof MatchNoDocsQuery);
        }

        // All of these regexes should be accelerated as the equivalent of the given QueryString query
        String acceleratedTests[][] = {
            { ".*foo.*", "eoo" },
            { "..foobar", "+eoo +ooa +oaa +aaq +aq_ +q__" },
            { "(maynotexist)?foobar", "+eoo +ooa +oaa +aaq +aq_ +q__" },
            { ".*/etc/passw.*", "+\\/es +esc +sc\\/ +c\\/o +\\/oa +oas +ass +ssw" },
            { ".*etc/passwd", "+esc +sc\\/ +\\/oa +oas +ass +ssw +wc_ +c__" },
            { "(http|ftp)://foo.*", "+\\/\\/\\/ +\\/\\/e +\\/eo +eoo +((+gss +sso) eso)" },
            { "[Pp][Oo][Ww][Ee][Rr][Ss][Hh][Ee][Ll][Ll]\\.[Ee][Xx][Ee]", "+_oo +owe +eqs +sge +ekk +k\\/e +ewe +e__" },
            { "foo<1-100>bar", "+_eo +eoo +aaq +aq_ +q__" },
            { "(aaa.+&.+bbb)cat", "+cas +as_ +s__" },
            { ".a", "a__" } };
        for (String[] test : acceleratedTests) {
            String regex = test[0];
            String expectedAccelerationQueryString = test[1].replaceAll("_", "" + WildcardFieldMapper.TOKEN_START_OR_END_CHAR);
            Query wildcardFieldQuery = wildcardFieldType.fieldType().regexpQuery(regex, RegExp.ALL, 0, 20000, null, MOCK_CONTEXT);
            testExpectedAccelerationQuery(regex, wildcardFieldQuery, expectedAccelerationQueryString);
        }

        // Case-insensitive parsing expands each class of case variants, so make sure they still join into contiguous ngrams:
        // case-insensitively, [Pp][Oo][Ww][Ee][Rr] should be accelerated just like the case-sensitive power
        // Likewise alternatives that differ only in case should merge and join their neighbours, as they do case-sensitively
        String caseVariantAlternatives = "(Foo|foo)bar";
        testExpectedAccelerationQuery(
            caseVariantAlternatives,
            wildcardFieldType.fieldType()
                .regexpQuery(caseVariantAlternatives, RegExp.ALL, RegExp.CASE_INSENSITIVE, 20000, null, MOCK_CONTEXT),
            getSimplifiedApproximationQuery(
                ((BinaryDvConfirmedQuery) wildcardFieldType.fieldType().regexpQuery("foobar", RegExp.ALL, 0, 20000, null, MOCK_CONTEXT))
                    .getApproximationQuery()
            )
        );
        // Case-insensitive parsing lists every case variant of each character in a class, here 16 entries for 4 characters that
        // are all variants of each other, so the class must not count as too large to represent
        MappedFieldType wc = wildcardFieldType.fieldType();
        testExpectedAccelerationQuery(
            "[\u03B8\u0398\u03D1\u03F4]ower",
            wc.regexpQuery("[\u03B8\u0398\u03D1\u03F4]ower", RegExp.ALL, RegExp.CASE_INSENSITIVE, 20000, null, MOCK_CONTEXT),
            getSimplifiedApproximationQuery(
                ((BinaryDvConfirmedQuery) wc.regexpQuery("\u03B8ower", RegExp.ALL, RegExp.CASE_INSENSITIVE, 20000, null, MOCK_CONTEXT))
                    .getApproximationQuery()
            )
        );
        String caseVariantClasses = "[Pp][Oo][Ww][Ee][Rr]";
        testExpectedAccelerationQuery(
            caseVariantClasses,
            wildcardFieldType.fieldType().regexpQuery(caseVariantClasses, RegExp.ALL, RegExp.CASE_INSENSITIVE, 20000, null, MOCK_CONTEXT),
            "+_oo +oow +owe +weq +eq_ +q__".replaceAll("_", "" + WildcardFieldMapper.TOKEN_START_OR_END_CHAR)
        );

        // All these expressions should rewrite to just the verification query (there's no ngram acceleration)
        // TODO we can possibly improve on some of these
        String matchAllButVerifyTests[] = {
            "..",
            "(a)?",
            "(a|b){0,3}",
            "((foo)?|(foo|bar)?)",
            "@&~(abc.+)",
            "aaa.+&.+bbb",
            "a*",
            "...*..",
            "\\w",
            "\\W",
            "\\s",
            "\\S",
            "\\d",
            "\\D" };
        for (String regex : matchAllButVerifyTests) {
            Query wildcardFieldQuery = wildcardFieldType.fieldType().regexpQuery(regex, RegExp.ALL, 0, 20000, null, MOCK_CONTEXT);
            BinaryDvConfirmedQuery q = (BinaryDvConfirmedQuery) wildcardFieldQuery;
            Query approximationQuery = unwrapAnyBoost(q.getApproximationQuery());
            approximationQuery = getSimplifiedApproximationQuery(q.getApproximationQuery());
            assertTrue(
                regex + " was not a pure verify query " + formatQuery(wildcardFieldQuery),
                approximationQuery instanceof MatchAllDocsQuery
            );
        }

        // A ~X tells nothing about the ngrams a match has, so it is accelerated like a .* in its place
        String complementTests[][] = {
            { "foo~(bar)baz", "foo.*baz" },
            { "(foo|~b)bar", "(foo|.*)bar" },
            { "@&~(abc.+)", "@" },
            { "~(abc)", ".*" } };
        for (String[] test : complementTests) {
<<<<<<< HEAD
            Query complement = wc.regexpQuery(test[0], RegexpComplement.ALL, 0, 20000, null, MOCK_CONTEXT);
=======
            Query complement = wc.regexpQuery(test[0], RegExp.ALL | RegExp.DEPRECATED_COMPLEMENT, 0, 20000, null, MOCK_CONTEXT);
>>>>>>> 88844f8e813bf6973d20b82788258ab8bbdbddcf
            Query anyString = wc.regexpQuery(test[1], RegExp.ALL, 0, 20000, null, MOCK_CONTEXT);
            Query expected = anyString instanceof BinaryDvConfirmedQuery q ? q.getApproximationQuery() : Queries.ALL_DOCS_INSTANCE;
            testExpectedAccelerationQuery(test[0], complement, getSimplifiedApproximationQuery(expected));
        }

        // Documentation - regexes that do try accelerate but we would like to improve in future versions.
        String suboptimalTests[][] = {
            // TODO short wildcards like a* OR b* aren't great so we just drop them.
            // Ideally we would attach to successors to create (acd OR bcd)
            { "[ab]cd", "+cc_ +c__" } };
        for (String[] test : suboptimalTests) {
            String regex = test[0];
            String expectedAccelerationQueryString = test[1].replaceAll("_", "" + WildcardFieldMapper.TOKEN_START_OR_END_CHAR);
            Query wildcardFieldQuery = wildcardFieldType.fieldType().regexpQuery(regex, RegExp.ALL, 0, 20000, null, MOCK_CONTEXT);

            testExpectedAccelerationQuery(regex, wildcardFieldQuery, expectedAccelerationQueryString);
        }

    }

    // Make error messages more readable
    String formatQuery(Query q) {
        return q.toString().replaceAll(WILDCARD_FIELD_NAME + ":", "").replaceAll(WildcardFieldMapper.TOKEN_START_STRING, "_");
    }

    public void testWildcardAcceleration() throws IOException, ParseException {

        // All these expressions should rewrite to MatchAll with no verification step required at all
        String superfastPattern[] = { "*", "**" };
        for (String pattern : superfastPattern) {
            Query wildcardFieldQuery = wildcardFieldType.fieldType().wildcardQuery(pattern, null, MOCK_CONTEXT);
            assertTrue(
                pattern + " was not a pure match all query " + formatQuery(wildcardFieldQuery),
                wildcardFieldQuery instanceof FieldExistsQuery
            );
        }

        // All of these patterns should be accelerated.
        String tests[][] = {
            { "*foobar", "+eoo +ooa +oaa +aaq +aq_ +q__" },
            { "foobar*", "+_eo +eoo +ooa +oaa +aaq" },
            { "foo\\*bar*", "+_eo +eoo +oo\\/ +o\\/a +\\/aa +aaq" },
            { "foo\\?bar*", "+_eo +eoo +oo\\/ +o\\/a +\\/aa +aaq" },
            { "foo*bar", "+_eo +eoo +aaq +aq_ +q__" },
            { "foo?bar", "+_eo +eoo +aaq +aq_ +q__" },
            { "?foo*bar?", "+eoo +aaq" },
            { "*c", "c__" } };
        for (String[] test : tests) {
            String pattern = test[0];
            String expectedAccelerationQueryString = test[1].replaceAll("_", "" + WildcardFieldMapper.TOKEN_START_OR_END_CHAR);
            Query wildcardFieldQuery = wildcardFieldType.fieldType().wildcardQuery(pattern, null, MOCK_CONTEXT);
            testExpectedAccelerationQuery(pattern, wildcardFieldQuery, expectedAccelerationQueryString);
            assertTrue(unwrapAnyConstantScore(wildcardFieldQuery) instanceof BinaryDvConfirmedQuery);
        }

        // TODO All these expressions have no acceleration at all and could be improved
        // A ? needs a character, so the stored value must be checked even where a * follows or precedes it
        String slowPatterns[] = { "??", "*?", "?*", "??*" };
        for (String pattern : slowPatterns) {
            Query wildcardFieldQuery = wildcardFieldType.fieldType().wildcardQuery(pattern, null, MOCK_CONTEXT);
            wildcardFieldQuery = unwrapAnyConstantScore(wildcardFieldQuery);
            BinaryDvConfirmedQuery q = (BinaryDvConfirmedQuery) wildcardFieldQuery;
            assertTrue(
                pattern + " was not as slow as we assumed " + formatQuery(wildcardFieldQuery),
                q.getApproximationQuery() instanceof MatchAllDocsQuery
            );
        }

    }

    public void testQueryCachingEqualityFromAutomaton() {
        String pattern = "A*b*B?a";
        // Case sensitivity matters when it comes to caching
        Query csQ = BinaryDvConfirmedQuery.fromWildcardQuery(
            Queries.ALL_DOCS_INSTANCE,
            "field",
            pattern,
            false,
            BinaryDocValuesFormat.SEPARATE_COUNT,
            NoopCircuitBreaker.INSTANCE
        );
        Query ciQ = BinaryDvConfirmedQuery.fromWildcardQuery(
            Queries.ALL_DOCS_INSTANCE,
            "field",
            pattern,
            true,
            BinaryDocValuesFormat.SEPARATE_COUNT,
            NoopCircuitBreaker.INSTANCE
        );
        assertNotEquals(csQ, ciQ);
        assertNotEquals(csQ.hashCode(), ciQ.hashCode());

        // Same query should be equal
        Query csQ2 = BinaryDvConfirmedQuery.fromWildcardQuery(
            Queries.ALL_DOCS_INSTANCE,
            "field",
            pattern,
            false,
            BinaryDocValuesFormat.SEPARATE_COUNT,
            NoopCircuitBreaker.INSTANCE
        );
        assertEquals(csQ, csQ2);
        assertEquals(csQ.hashCode(), csQ2.hashCode());

        // Different binary doc values format should not be equal
        Query arrayOrderQ = BinaryDvConfirmedQuery.fromWildcardQuery(
            Queries.ALL_DOCS_INSTANCE,
            "field",
            pattern,
            false,
            BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL,
            NoopCircuitBreaker.INSTANCE
        );
        assertNotEquals(csQ, arrayOrderQ);
        assertNotEquals(csQ.hashCode(), arrayOrderQ.hashCode());
    }

    public void testQueryCachingEqualityFromTerms() {
        Query csQ = BinaryDvConfirmedQuery.fromTerms(
            Queries.ALL_DOCS_INSTANCE,
            "field",
            BinaryDocValuesFormat.SEPARATE_COUNT,
            new BytesRef("termA")
        );
        Query ciQ = BinaryDvConfirmedQuery.fromTerms(
            Queries.ALL_DOCS_INSTANCE,
            "field",
            BinaryDocValuesFormat.SEPARATE_COUNT,
            new BytesRef("termB")
        );
        assertNotEquals(csQ, ciQ);
        assertNotEquals(csQ.hashCode(), ciQ.hashCode());

        // Same query should be equal
        Query csQ2 = BinaryDvConfirmedQuery.fromTerms(
            Queries.ALL_DOCS_INSTANCE,
            "field",
            BinaryDocValuesFormat.SEPARATE_COUNT,
            new BytesRef("termA")
        );
        assertEquals(csQ, csQ2);
        assertEquals(csQ.hashCode(), csQ2.hashCode());

        // Different binary doc values format should not be equal
        Query arrayOrderQ = BinaryDvConfirmedQuery.fromTerms(
            Queries.ALL_DOCS_INSTANCE,
            "field",
            BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL,
            new BytesRef("termA")
        );
        assertNotEquals(csQ, arrayOrderQ);
        assertNotEquals(csQ.hashCode(), arrayOrderQ.hashCode());
    }

    public void testVisit() {
        Query query = wildcardFieldType.fieldType().wildcardQuery("*00363faa-1a2a-af71-8353*", null, MOCK_CONTEXT);
        int[] totalQueries = new int[] { 0 };
        query.visit(new QueryVisitor() {
            @Override
            public void visitLeaf(Query query) {
                totalQueries[0]++;
            }

            @Override
            public void consumeTerms(Query query, Term... terms) {
                totalQueries[0]++;
            }

            @Override
            public void consumeTermsMatching(Query query, String field, Supplier<ByteRunnable> automaton) {
                totalQueries[0]++;
            }
        });
        // the value has more ngrams than a value is looked up by, plus the query that confirms them
        assertThat(totalQueries[0], equalTo(WildcardFieldMapper.MAX_NGRAMS_PER_VALUE + 1));
    }

    public void testRegexpLiteralsAreLookedUpByFewNgrams() {
        String literal = randomAlphaOfLength(randomIntBetween(40, 200));
        Query query = wildcardFieldType.fieldType().regexpQuery(".*" + literal + ".*", RegExp.ALL, 0, 20000, null, MOCK_CONTEXT);
        int[] terms = new int[] { 0 };
        query.visit(new QueryVisitor() {
            @Override
            public void consumeTerms(Query query, Term... queryTerms) {
                terms[0] += queryTerms.length;
            }
        });
        assertThat(terms[0], equalTo(WildcardFieldMapper.MAX_NGRAMS_PER_VALUE));
    }

    private static LinkedHashSet<QueryNgram> ngrams(int count, boolean constrained) {
        LinkedHashSet<QueryNgram> ngrams = new LinkedHashSet<>();
        for (int i = 0; i < count; i++) {
            ngrams.add(new QueryNgram(constrained ? Set.of(String.format(Locale.ROOT, "%03d", i)) : Set.of(), false));
        }
        return ngrams;
    }

    public void testValuesWithFewNgramsAreLookedUpByAllOfThem() {
        LinkedHashSet<QueryNgram> ngrams = ngrams(randomIntBetween(1, WildcardFieldMapper.MAX_NGRAMS_PER_VALUE), true);
        assertThat(WildcardFieldType.selectNgrams(ngrams), equalTo(List.copyOf(ngrams)));
    }

    public void testValuesWithMoreNgramsAreLookedUpBySpreadNotByPrefix() {
        int count = randomIntBetween(WildcardFieldMapper.MAX_NGRAMS_PER_VALUE + 1, 500);
        List<QueryNgram> all = List.copyOf(ngrams(count, true));

        List<QueryNgram> selected = WildcardFieldType.selectNgrams(new LinkedHashSet<>(all));

        assertThat(selected.size(), equalTo(WildcardFieldMapper.MAX_NGRAMS_PER_VALUE));
        assertThat(selected.getFirst(), equalTo(all.getFirst()));
        assertThat(selected.getLast(), equalTo(all.getLast()));
        int previous = -1;
        for (QueryNgram ngram : selected) {
            int position = all.indexOf(ngram);
            assertThat("the ngrams stay in the order of the value", position, greaterThan(previous));
            previous = position;
        }
    }

    public void testUnconstrainedNgramsAreNotChosenWhenOthersAreAvailable() {
        // A set holds each unconstrained ngram once, so there are at most two: partial or not
        LinkedHashSet<QueryNgram> mixed = new LinkedHashSet<>();
        mixed.add(new QueryNgram(Set.of(), false));
        List<QueryNgram> constrained = List.copyOf(ngrams(randomIntBetween(1, 100), true));
        mixed.addAll(constrained);
        mixed.add(new QueryNgram(Set.of(), true));

        List<QueryNgram> selected = WildcardFieldType.selectNgrams(mixed);

        assertThat(selected.isEmpty(), equalTo(false));
        for (QueryNgram ngram : selected) {
            assertThat(ngram.forms().isEmpty(), equalTo(false));
        }
        assertThat(selected.getFirst(), equalTo(constrained.getFirst()));
        assertThat(selected.getLast(), equalTo(constrained.getLast()));
    }

    public void testOneUnconstrainedNgramIsKeptWhenNothingElseIsLeft() {
        LinkedHashSet<QueryNgram> unconstrained = new LinkedHashSet<>();
        unconstrained.add(new QueryNgram(Set.of(), false));
        unconstrained.add(new QueryNgram(Set.of(), true));

        assertThat(WildcardFieldType.selectNgrams(unconstrained), equalTo(List.of(unconstrained.getFirst())));
        assertThat(WildcardFieldType.selectNgrams(new LinkedHashSet<>()), equalTo(List.of()));
    }

    public void testQueriesForTheSameValueAreEqual() {
        String value = "http://" + randomAlphaOfLength(randomIntBetween(30, 200));
        assertEquals(
            wildcardFieldType.fieldType().termQuery(value, MOCK_CONTEXT),
            wildcardFieldType.fieldType().termQuery(value, MOCK_CONTEXT)
        );
        assertEquals(
            wildcardFieldType.fieldType().wildcardQuery("*" + value + "*", null, MOCK_CONTEXT),
            wildcardFieldType.fieldType().wildcardQuery("*" + value + "*", null, MOCK_CONTEXT)
        );
    }

    /** The index analysis folds characters together, so the tails use letters and digits, which are never folded into each other. */
    public void testLongValuesWithTheSamePrefixAreLookedUpByDifferentNgrams() {
        String prefix = "http://www.example.com/path/";
        Query first = wildcardFieldType.fieldType().termQuery(prefix + "zyxwvutsrqzyxwvutsrq", MOCK_CONTEXT);
        Query second = wildcardFieldType.fieldType().termQuery(prefix + "56789056789056789056", MOCK_CONTEXT);

        assertNotEquals(
            ((BinaryDvConfirmedQuery) first).getApproximationQuery(),
            ((BinaryDvConfirmedQuery) second).getApproximationQuery()
        );
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", "wildcard");
    }

    @Override
    protected Object getSampleValueForDocument() {
        return "test";
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck("null_value", b -> b.field("null_value", "foo"));
        checker.registerUpdateCheck(
            "ignore_above",
            b -> b.field("ignore_above", 256),
            m -> assertEquals(256, ((WildcardFieldMapper) m).ignoreAbove().get())
        );

    }

    static class FuzzyTest {
        String pattern;
        int prefixLength;
        Fuzziness fuzziness;
        boolean transpositions;
        String expectedPrefixQuery;
        int expectedMinShouldMatch;
        String ngrams;

        FuzzyTest(
            String pattern,
            int prefixLength,
            Fuzziness fuzziness,
            boolean transpositions,
            String expectedPrefixQuery,
            int expectedMinShouldMatch,
            String ngrams
        ) {
            super();
            this.pattern = pattern;
            this.prefixLength = prefixLength;
            this.fuzziness = fuzziness;
            this.transpositions = transpositions;
            this.expectedPrefixQuery = expectedPrefixQuery;
            this.expectedMinShouldMatch = expectedMinShouldMatch;
            this.ngrams = ngrams;
        }

        Query getFuzzyQuery() {
            return wildcardFieldType.fieldType().fuzzyQuery(pattern, fuzziness, prefixLength, 50, transpositions, MOCK_CONTEXT);
        }

        Query getExpectedApproxQuery() throws ParseException {
            BooleanQuery.Builder bq = new BooleanQuery.Builder();
            if (expectedPrefixQuery != null) {
                String[] tokens = expectedPrefixQuery.split(" ");
                Query prefixQuery = null;
                if (tokens.length == 1) {
                    prefixQuery = new TermQuery(
                        new Term(WILDCARD_FIELD_NAME, tokens[0].replaceAll("_", WildcardFieldMapper.TOKEN_START_STRING))
                    );
                } else {
                    BooleanQuery.Builder pqb = new BooleanQuery.Builder();
                    for (String token : tokens) {
                        Query ngramQuery = new TermQuery(
                            new Term(WILDCARD_FIELD_NAME, token.replaceAll("_", WildcardFieldMapper.TOKEN_START_STRING))
                        );
                        pqb.add(ngramQuery, Occur.MUST);
                    }
                    prefixQuery = pqb.build();
                }

                if (ngrams == null) {
                    return prefixQuery;
                }
                bq.add(prefixQuery, Occur.MUST);
            }

            if (ngrams != null) {
                BooleanQuery.Builder nq = new BooleanQuery.Builder();
                String[] tokens = ngrams.split(" ");
                for (String token : tokens) {
                    Query ngramQuery = new TermQuery(
                        new Term(WILDCARD_FIELD_NAME, token.replaceAll("_", WildcardFieldMapper.TOKEN_START_STRING))
                    );
                    nq.add(ngramQuery, Occur.SHOULD);
                }
                nq.setMinimumNumberShouldMatch(expectedMinShouldMatch);
                bq.add(nq.build(), Occur.MUST);
            }
            if (expectedPrefixQuery == null && ngrams == null) {
                return Queries.ALL_DOCS_INSTANCE;
            }
            return bq.build();
        }
    }

    public void testFuzzyAcceleration() throws IOException, ParseException {

        // With transpositions the ngrams are every 4th, not every 3rd, as a transposition could change two ngrams that follow each other
        FuzzyTest[] tests = {
            new FuzzyTest("123456", 0, Fuzziness.ONE, false, null, 1, "113 355"),
            new FuzzyTest("123456", 0, Fuzziness.ONE, true, null, 0, null),
            new FuzzyTest("1234567890", 2, Fuzziness.ONE, false, "_11", 1, "335 577"),
            new FuzzyTest("1234567890", 2, Fuzziness.ONE, true, "_11", 1, "335 779"),
            new FuzzyTest("12345678901", 2, Fuzziness.ONE, false, "_11", 2, "335 577 901"),
            new FuzzyTest("12345678901", 2, Fuzziness.ONE, true, "_11", 1, "335 779"),
            new FuzzyTest("12345678", 4, Fuzziness.ONE, false, "_11 113 133", 0, null),
            new FuzzyTest("12345678", 4, Fuzziness.ONE, true, "_11 113 133", 0, null) };
        for (FuzzyTest test : tests) {
            Query wildcardFieldQuery = test.getFuzzyQuery();
            testExpectedAccelerationQuery(test.pattern, wildcardFieldQuery, getSimplifiedApproximationQuery(test.getExpectedApproxQuery()));
        }
    }

    static class RangeTest {
        String lower;
        String upper;
        String ngrams;

        RangeTest(String lower, String upper, String ngrams) {
            super();
            this.lower = lower;
            this.upper = upper;
            this.ngrams = ngrams;
        }

        Query getRangeQuery() {
            return wildcardFieldType.fieldType().rangeQuery(lower, upper, true, true, null, null, null, MOCK_CONTEXT);
        }

        Query getExpectedApproxQuery() throws ParseException {
            BooleanQuery.Builder bq = new BooleanQuery.Builder();
            if (ngrams != null) {
                String[] tokens = ngrams.split(" ");
                for (String token : tokens) {
                    Query ngramQuery = new TermQuery(
                        new Term(WILDCARD_FIELD_NAME, token.replaceAll("_", WildcardFieldMapper.TOKEN_START_STRING))
                    );
                    bq.add(ngramQuery, Occur.MUST);
                }
            }
            return bq.build();
        }
    }

    public void testRangeAcceleration() throws IOException, ParseException {

        RangeTest[] tests = {
            new RangeTest("c:/a.txt", "c:/z.txt", "_c/ c//"),
            new RangeTest(
                "C:/ProgramFiles/a.txt",
                "C:/ProgramFiles/z/txt",
                "_c/ c// //o /oq oqo qog ogq gqa qam ame mei eik ike kes es/"
            ), };
        for (RangeTest test : tests) {
            Query wildcardFieldQuery = test.getRangeQuery();
            testExpectedAccelerationQuery(test.lower + "-" + test.upper, wildcardFieldQuery, test.getExpectedApproxQuery());
        }
    }

    void testExpectedAccelerationQuery(String regex, Query combinedQuery, String expectedAccelerationQueryString) throws ParseException,
        IOException {

        QueryParser qsp = new QueryParser(WILDCARD_FIELD_NAME, new KeywordAnalyzer());
        Query expectedAccelerationQuery = qsp.parse(expectedAccelerationQueryString);
        testExpectedAccelerationQuery(regex, combinedQuery, expectedAccelerationQuery);
    }

    private Query unwrapAnyConstantScore(Query q) {
        if (q instanceof ConstantScoreQuery csq) {
            return csq.getQuery();
        } else {
            return q;
        }
    }

    private Query unwrapAnyBoost(Query q) {
        if (q instanceof BoostQuery csq) {
            return csq.getQuery();
        } else {
            return q;
        }
    }

    void testExpectedAccelerationQuery(String regex, Query combinedQuery, Query expectedAccelerationQuery) throws ParseException,
        IOException {
        BinaryDvConfirmedQuery cq = (BinaryDvConfirmedQuery) unwrapAnyConstantScore(combinedQuery);
        Query approximationQuery = cq.getApproximationQuery();
        approximationQuery = getSimplifiedApproximationQuery(approximationQuery);
        String message = "regex: "
            + regex
            + "\nactual query: "
            + formatQuery(approximationQuery)
            + "\nexpected query: "
            + formatQuery(expectedAccelerationQuery)
            + "\n";
        assertEquals(message, expectedAccelerationQuery, approximationQuery);
    }

    // For comparison purposes rewrite and unwrap various superfluous parts to get to raw logic
    protected Query getSimplifiedApproximationQuery(Query approximationQuery) throws IOException {
        int numRewrites = 0;
        int maxNumRewrites = 100;
        for (; numRewrites < maxNumRewrites; numRewrites++) {
            Query newApprox = approximationQuery.rewrite(newSearcher(rewriteReader));
            if (newApprox == approximationQuery) {
                break;
            }
            approximationQuery = newApprox;

        }
        assertTrue(numRewrites < maxNumRewrites);
        approximationQuery = rewriteFiltersToMustsForComparisonPurposes(approximationQuery);
        return approximationQuery;
    }

    private Query rewriteFiltersToMustsForComparisonPurposes(Query q) {
        q = unwrapAnyBoost(q);
        q = unwrapAnyConstantScore(q);
        if (q instanceof BooleanQuery bq) {
            BooleanQuery.Builder result = new BooleanQuery.Builder();
            for (BooleanClause cq : bq.clauses()) {
                Query rewritten = rewriteFiltersToMustsForComparisonPurposes(cq.query());
                if (cq.occur() == Occur.FILTER) {
                    result.add(rewritten, Occur.MUST);
                } else {
                    result.add(rewritten, cq.occur());
                }
            }
            return result.build();
        }

        return q;
    }

    private String getRandomFuzzyPattern(HashSet<String> values, int edits, int prefixLength) {
        assert edits >= 0 && edits <= 2;
        // Pick one of the indexed document values to focus our queries on.
        String randomValue = values.toArray(new String[0])[randomIntBetween(0, values.size() - 1)];

        if (edits == 0) {
            return randomValue;
        }

        // A transposition of two adjacent characters is one edit, but it changes two ngrams when they are on the boundary of two
        if (randomValue.length() - prefixLength >= 2 && randomBoolean()) {
            int swapAt = randomIntBetween(prefixLength, randomValue.length() - 2);
            char[] chars = randomValue.toCharArray();
            char swapped = chars[swapAt];
            chars[swapAt] = chars[swapAt + 1];
            chars[swapAt + 1] = swapped;
            randomValue = new String(chars);
            edits--;
        }

        if (edits > 0 && randomValue.length() > prefixLength) {
            randomValue = randomValue.substring(0, prefixLength) + "C" + randomValue.substring(prefixLength);
            edits--;
        }

        if (edits > 0) {
            randomValue = randomValue + "a";
        }
        return randomValue;
    }

    private TermRangeQuery getRandomRange(HashSet<String> values) {
        // Pick one of the indexed document values to focus our queries on.
        String randomValue = values.toArray(new String[0])[randomIntBetween(0, values.size() - 1)];
        StringBuilder upper = new StringBuilder();
        // Pick a part of the string to change
        int substitutionPoint = randomIntBetween(0, randomValue.length() - 1);
        int substitutionLength = randomIntBetween(1, Math.min(10, randomValue.length() - substitutionPoint));

        // Add any head to the result, unchanged
        if (substitutionPoint > 0) {
            upper.append(randomValue.substring(0, substitutionPoint));
        }

        // Modify the middle...
        String replacementPart = randomValue.substring(substitutionPoint, substitutionPoint + substitutionLength);
        // .-replace all a chars with z
        upper.append(replacementPart.replaceAll("a", "z"));

        // add any remaining tail, unchanged
        if (substitutionPoint + substitutionLength <= randomValue.length() - 1) {
            upper.append(randomValue.substring(substitutionPoint + substitutionLength));
        }
        return new TermRangeQuery(
            WILDCARD_FIELD_NAME,
            new BytesRef(randomValue),
            new BytesRef(upper.toString()),
            randomBoolean(),
            randomBoolean()
        );
    }

    private String getRandomRegexPattern(HashSet<String> values) {
        // Pick one of the indexed document values to focus our queries on.
        String randomValue = values.toArray(new String[0])[randomIntBetween(0, values.size() - 1)];
        return convertToRandomRegex(randomValue);
    }

    // Produces a random regex string guaranteed to match the provided value when ~ is read as complement
    protected String convertToRandomRegex(String randomValue) {
        StringBuilder result = new StringBuilder();
        // Pick a part of the string to change
        int substitutionPoint = randomIntBetween(0, randomValue.length() - 1);
        int substitutionLength = randomIntBetween(1, Math.min(10, randomValue.length() - substitutionPoint));

        // Add any head to the result, unchanged
        if (substitutionPoint > 0) {
            result.append(randomValue.substring(0, substitutionPoint));
        }

        // Modify the middle...
        String replacementPart = randomValue.substring(substitutionPoint, substitutionPoint + substitutionLength);
        int mutation = randomIntBetween(0, 12);
        switch (mutation) {
            case 0 ->
                // OR with random alpha of same length
                result.append("(" + replacementPart + "|c" + randomABString(replacementPart.length()) + ")");
            case 1 ->
                // OR with non-existant value
                result.append("(" + replacementPart + "|doesnotexist)");
            case 2 ->
                // OR with another randomised regex (used to create nested levels of expression).
                result.append("(" + convertToRandomRegex(replacementPart) + "|doesnotexist)");
            case 3 ->
                // Star-replace all ab sequences.
                result.append(replacementPart.replaceAll("ab", ".*"));
            case 4 ->
                // .-replace all b chars
                result.append(replacementPart.replaceAll("b", "."));
            case 5 ->
                // length-limited stars {1,2}
                result.append(".{1," + replacementPart.length() + "}");
            case 6 ->
                // replace all chars with .
                result.append(replacementPart.replaceAll(".", "."));
            case 7 -> {
                // OR with uppercase chars eg [aA] (many of these sorts of expression in the wild..
                char[] chars = replacementPart.toCharArray();
                for (char c : chars) {
                    result.append("[" + c + Character.toUpperCase(c) + "]");
                }
            }
            case 8 ->
                // NOT a character - replace all b's with "not a"
                result.append(replacementPart.replaceAll("b", "[^a]"));
            case 9 ->
                // Make whole part repeatable 1 or more times
                result.append("(" + replacementPart + ")+");
            case 10 ->
                // Make whole part repeatable 0 or more times
                result.append("(" + replacementPart + ")?");
            case 11 ->
                // all but ... syntax
                result.append("@&~(doesnotexist.+)");
            case 12 ->
                // complement inside a concatenation - replace all b chars with "anything but a"
                result.append(replacementPart.replaceAll("b", "~a"));
        }
        // add any remaining tail, unchanged
        if (substitutionPoint + substitutionLength <= randomValue.length() - 1) {
            result.append(randomValue.substring(substitutionPoint + substitutionLength));
        }

        // Assert our randomly generated regex actually matches the provided raw input.
        Automaton automaton = Operations.determinize(
            RegexpComplement.toAutomaton(result.toString(), RegexpComplement.ALL, 0),
            Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
        );
        ByteRunAutomaton bytesMatcher = new ByteRunAutomaton(automaton);
        BytesRef br = new BytesRef(randomValue);
        assertTrue(
            "["
                + result.toString()
                + "]should match ["
                + randomValue
                + "]"
                + substitutionPoint
                + "-"
                + substitutionLength
                + "/"
                + randomValue.length(),
            bytesMatcher.run(br.bytes, br.offset, br.length)
        );
        return result.toString();
    }

    protected MappedFieldType provideMappedFieldType(String name) {
        if (name.equals(WILDCARD_FIELD_NAME)) {
            return wildcardFieldType.fieldType();
        } else {
            return keywordFieldType.fieldType();
        }
    }

    protected final SearchExecutionContext createMockContext() {
        Index index = new Index(randomAlphaOfLengthBetween(1, 10), "_na_");
        IndexSettings idxSettings = IndexSettingsModule.newIndexSettings(
            index,
            Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build()
        );
        BitsetFilterCache bitsetFilterCache = new BitsetFilterCache(idxSettings, Mockito.mock(BitsetFilterCache.Listener.class));
        BiFunction<MappedFieldType, FieldDataContext, IndexFieldData<?>> indexFieldDataLookup = (fieldType, fdc) -> {
            IndexFieldData.Builder builder = fieldType.fielddataBuilder(fdc);
            return builder.build(new IndexFieldDataCache.None(), null);
        };
        MappingLookup lookup = MappingLookup.fromMapping(Mapping.EMPTY, randomFrom(IndexMode.availableModes()));
        MapperService mapperService = mock(MapperService.class);
        when(mapperService.getIdFieldDataEnabled()).thenReturn(() -> false);
        return new SearchExecutionContext(
            0,
            0,
            idxSettings,
            bitsetFilterCache,
            indexFieldDataLookup,
            mapperService,
            lookup,
            null,
            null,
            parserConfig(),
            null,
            null,
            null,
            () -> randomNonNegativeLong(),
            null,
            null,
            () -> true,
            null,
            emptyMap(),
            null,
            MapperMetrics.NOOP,
            SearchExecutionContextHelper.SHARD_SEARCH_STATS
        ) {
            @Override
            public MappedFieldType getFieldType(String name) {
                return provideMappedFieldType(name);
            }

            @Override
            public NestedLookup nestedLookup() {
                return NestedLookup.EMPTY;
            }
        };
    }

    private void addFields(LuceneDocument parseDoc, Document doc, String docContent) throws IOException {
        ArrayList<IndexableField> fields = new ArrayList<>();
        wildcardFieldType.createFields(docContent, parseDoc, fields, false);

        for (IndexableField indexableField : fields) {
            doc.add(indexableField);
        }
        // Add keyword fields too
        doc.add(new SortedSetDocValuesField(KEYWORD_FIELD_NAME, new BytesRef(docContent)));
        doc.add(new StringField(KEYWORD_FIELD_NAME, docContent, Field.Store.YES));
    }

    private void indexDoc(LuceneDocument parseDoc, Document doc, RandomIndexWriter iw) throws IOException {
        IndexableField field = parseDoc.getByKey(wildcardFieldType.fullPath());
        if (field != null) {
            doc.add(field);
            // SeparateCount format stores the value count in a companion numeric doc values field (".counts").
            // It must be copied alongside the main binary field for MultiValuedSortableBinaryDocValues to decode values.
            if (field instanceof MultiValuedBinaryDocValuesField.SeparateCount separateCount) {
                doc.add(separateCount.countField());
            } else {
                fail("unexpected indexable field type: " + field.getClass().getName());
            }
        }
        iw.addDocument(doc);
    }

    static String randomABString(int minLength) {
        StringBuilder sb = new StringBuilder();
        while (sb.length() < minLength) {
            if (randomBoolean()) {
                if (randomBoolean()) {
                    sb.append("a");
                } else {
                    sb.append("A");
                }
            } else {
                sb.append("b");
            }
        }
        return sb.toString();
    }

    private void randomSyntaxChar(StringBuilder sb) {
        switch (randomInt(3)) {
            case 0 -> sb.append(WildcardQuery.WILDCARD_CHAR);
            case 1 -> sb.append(WildcardQuery.WILDCARD_STRING);
            case 2 -> {
                sb.append(WildcardQuery.WILDCARD_ESCAPE);
                sb.append(WildcardQuery.WILDCARD_STRING);
            }
            case 3 -> {
                sb.append(WildcardQuery.WILDCARD_ESCAPE);
                sb.append(WildcardQuery.WILDCARD_CHAR);
            }
        }
    }

    private String getRandomWildcardPattern() {
        StringBuilder sb = new StringBuilder();
        int numFragments = 1 + randomInt(4);
        if (randomInt(10) == 1) {
            randomSyntaxChar(sb);
        }
        for (int i = 0; i < numFragments; i++) {
            if (i > 0) {
                randomSyntaxChar(sb);
            }
            sb.append(randomABString(1 + randomInt(6)));
        }
        if (randomInt(10) == 1) {
            randomSyntaxChar(sb);
        }
        return sb.toString();
    }

    @Override
    protected String generateRandomInputValue(MappedFieldType ft) {
        return randomAlphaOfLengthBetween(1, 100);
    }

    @Override
    protected boolean dedupAfterFetch() {
        return true;
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        throw new AssumptionViolatedException("not supported");
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return false;
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        assertFalse("ignore_malformed is not supported by [wildcard] field", ignoreMalformed);
        // createSytheticSourceMapperService uses standard mode, which stores ignored values in stored fields (no sorting)
        return new WildcardSyntheticSourceSupport(false, false);
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupportColumnar(boolean ignoreMalformed) {
        assertFalse("ignore_malformed is not supported by [wildcard] field", ignoreMalformed);
        return new WildcardSyntheticSourceSupport(false, true);
    }

    static class WildcardSyntheticSourceSupport implements SyntheticSourceSupport {
        private final Integer ignoreAbove = randomBoolean() ? null : between(10, 100);
        private final boolean allIgnored = ignoreAbove != null && rarely();
        private final String nullValue = usually() ? null : randomAlphaOfLength(2);
        private final boolean sortIgnoredValues;
        private final boolean isColumnar;

        WildcardSyntheticSourceSupport(boolean sortIgnoredValues, boolean isColumnar) {
            this.sortIgnoredValues = sortIgnoredValues;
            this.isColumnar = isColumnar;
        }

        @Override
        public boolean isColumnar() {
            return isColumnar;
        }

        @Override
        public SyntheticSourceExample example(int maxValues) {
            if (randomBoolean()) {
                Tuple<String, String> v = generateValue();
                return new SyntheticSourceExample(v.v1(), v.v2(), this::mapping);
            }
            List<Tuple<String, String>> values = randomList(1, maxValues, this::generateValue);
            List<String> in = values.stream().map(Tuple::v1).toList();
            List<String> docValuesValues = new ArrayList<>();
            List<String> ignoredValues = new ArrayList<>();
            boolean ignoreAboveIsNoOp = isColumnar;
            values.stream().map(Tuple::v2).forEach(v -> {
                if (ignoreAboveIsNoOp == false && ignoreAbove != null && v.length() > ignoreAbove) {
                    ignoredValues.add(v);
                } else {
                    docValuesValues.add(v);
                }
            });

            // Strictly columnar index modes preserve insertion order and duplicates; otherwise values are deduplicated and sorted.
            List<String> outList;
            if (isColumnar) {
                outList = new ArrayList<>(docValuesValues);
            } else {
                outList = new ArrayList<>(new HashSet<>(docValuesValues));
                Collections.sort(outList);
            }

            // in columnar mode, ignored values are stored in sorted binary doc values
            boolean sortIgnored = isColumnar || sortIgnoredValues;
            if (sortIgnored) {
                // binary doc values deduplicate and sort values
                List<String> sortedExtraValues = new ArrayList<>(new HashSet<>(ignoredValues));
                Collections.sort(sortedExtraValues);
                outList.addAll(sortedExtraValues);
            } else {
                // stored fields preserve insertion order
                outList.addAll(ignoredValues);
            }

            Object out = outList.size() == 1 ? outList.get(0) : outList;
            return new SyntheticSourceExample(in, out, this::mapping);
        }

        private Tuple<String, String> generateValue() {
            if (nullValue != null && randomBoolean()) {
                return Tuple.tuple(null, nullValue);
            }
            int length = 5;
            if (ignoreAbove != null && (allIgnored || randomBoolean())) {
                length = ignoreAbove + 5;
            }
            String v = randomAlphaOfLength(length);
            return Tuple.tuple(v, v);
        }

        private void mapping(XContentBuilder b) throws IOException {
            b.field("type", "wildcard");
            if (nullValue != null) {
                b.field("null_value", nullValue);
            }
            if (ignoreAbove != null) {
                b.field("ignore_above", ignoreAbove);
            }
        }

        @Override
        public List<SyntheticSourceInvalidExample> invalidExample() throws IOException {
            return List.of();
        }
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        return List.of(new SortShortcutSupport(this::minimalMapping, this::writeField, false));
    }

    @Override
    protected boolean supportsDocValuesSkippers() {
        return false;
    }

    public void testIgnoredFieldStoredInBinaryDocValuesForLogsDbIndex() throws IOException {
        // given
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name()).build();
        DocumentMapper mapper = createMapperService(
            IndexVersions.STORE_IGNORED_WILDCARD_FIELDS_IN_BINARY_DOC_VALUES,
            settings,
            fieldMapping(b -> b.field("type", "wildcard").field("ignore_above", 5))
        ).documentMapper();

        // when
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "valuetoolong").field("@timestamp", "2025-01-01T00:00:00Z")));

        // then
        assertFalse(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof org.apache.lucene.document.StoredField));
        assertTrue(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof MultiValuedBinaryDocValuesField));
    }

    public void testIgnoredFieldStoredInStoredFieldsForStandardIndex() throws IOException {
        // given
        Settings settings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();
        DocumentMapper mapper = createMapperService(
            IndexVersions.STORE_IGNORED_WILDCARD_FIELDS_IN_BINARY_DOC_VALUES,
            settings,
            fieldMapping(b -> b.field("type", "wildcard").field("ignore_above", 5))
        ).documentMapper();

        // when
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "valuetoolong")));

        // then
        assertTrue(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof org.apache.lucene.document.StoredField));
        assertFalse(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof MultiValuedBinaryDocValuesField));
    }

    public void testDocValuesUsesSeparateCountFormat() throws IOException {
        // given: a mapper created with the current index version
        DocumentMapper mapper = createMapperService(fieldMapping(b -> b.field("type", "wildcard"))).documentMapper();

        // when: indexing a document
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "testvalue")));

        // then: the doc values field should be SeparateCount format
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        var binaryDocValuesField = fields.stream().filter(f -> f instanceof MultiValuedBinaryDocValuesField.SeparateCount).findFirst();
        assertTrue("Should use SeparateCount format", binaryDocValuesField.isPresent());
    }

    public void testDocValuesUsesIntegratedCountFormatWithPreviousIndexVersion() throws IOException {
        // given: a mapper created with a pre-deprecation index version
        IndexVersion previousVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES);
        DocumentMapper mapper = createMapperService(previousVersion, fieldMapping(b -> b.field("type", "wildcard"))).documentMapper();

        // when: indexing a document
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "testvalue")));

        // then: the doc values field should be IntegratedCount format
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        var binaryDocValuesField = fields.stream().filter(f -> f instanceof MultiValuedBinaryDocValuesField.IntegratedCount).findFirst();
        assertTrue("Should use IntegratedCount format", binaryDocValuesField.isPresent());
    }

    public void testIgnoredFieldStoredInStoredFieldsInPreviousIndexVersion() throws IOException {
        // given
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.name()).build();
        DocumentMapper mapper = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.STORE_IGNORED_WILDCARD_FIELDS_IN_BINARY_DOC_VALUES),
            settings,
            fieldMapping(b -> b.field("type", "wildcard").field("ignore_above", 5))
        ).documentMapper();

        // when
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "valuetoolong").field("@timestamp", "2025-01-01T00:00:00Z")));

        // then
        assertTrue(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof org.apache.lucene.document.StoredField));
        assertFalse(doc.rootDoc().getFields("field._original").stream().anyMatch(f -> f instanceof MultiValuedBinaryDocValuesField));
    }

    /**
     * In strictly columnar index mode, the field's binary doc values are stored via
     * {@link MultiValuedBinaryDocValuesField.ArrayOrderInlineNull}, a different byte layout than the sorted-and-deduplicated format used
     * elsewhere. Query confirmation ({@link BinaryDvConfirmedQuery}) reads that binary doc values column directly, bypassing the field's
     * blockLoader/fielddata abstractions, so it must be told to decode the in-order format too; otherwise it misreads the bytes for any
     * multi-valued doc.
     */
    public void testQueriesAgainstMultiValuedDocInColumnarMode() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "wildcard")));
        DocumentMapper mapper = mapperService.documentMapper();

        withLuceneIndex(
            mapperService,
            iw -> { iw.addDocument(mapper.parse(source(b -> b.array("field", "aaaaa", "bbbbb"))).rootDoc()); },
            reader -> {
                IndexSearcher searcher = newSearcher(reader);
                SearchExecutionContext context = createSearchExecutionContext(mapperService, searcher);
                WildcardFieldMapper.WildcardFieldType fieldType = (WildcardFieldMapper.WildcardFieldType) mapperService.fieldType("field");

                assertEquals(1, searcher.count(fieldType.termQuery("bbbbb", context)));
                assertEquals(0, searcher.count(fieldType.termQuery("ccccc", context)));
                assertEquals(1, searcher.count(fieldType.wildcardQuery("bbb*", null, false, context)));
            }
        );
    }

    public void testColumnarModeUsesColumnarDocValuesFormat() throws IOException {
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService columnar = createMapperService(columnarSettings, fieldMapping(b -> b.field("type", "wildcard")));
        DocValuesFormat columnarFormat = new PerFieldFormatSupplier(columnar, BigArrays.NON_RECYCLING_INSTANCE, null)
            .getDocValuesFormatForField("field");
        assertEquals(ColumnarFormat.NAME, columnarFormat.getName());

        MapperService standard = createMapperService(fieldMapping(b -> b.field("type", "wildcard")));
        DocValuesFormat standardFormat = new PerFieldFormatSupplier(standard, BigArrays.NON_RECYCLING_INSTANCE, null)
            .getDocValuesFormatForField("field");
        assertNotEquals(ColumnarFormat.NAME, standardFormat.getName());
    }

    public void testColumnarIndexBeforeWildcardPayloadKeepsCurrentDocValuesFormat() throws IOException {
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_WILDCARD_PAYLOAD),
            columnarSettings,
            fieldMapping(b -> b.field("type", "wildcard"))
        );
        DocValuesFormat format = new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null)
            .getDocValuesFormatForField("field");
        assertNotEquals(ColumnarFormat.NAME, format.getName());
    }

    private void withColumnBatch(
        MapperService mapperService,
        String field,
        CheckedConsumer<MappedColumns, Exception> assertions,
        String... sources
    ) throws Exception {
        final int docCount = sources.length;
        final BytesReference[] sourceBytesArray = new BytesReference[docCount];
        final IndexRequest[] requests = new IndexRequest[docCount];
        for (int i = 0; i < docCount; i++) {
            sourceBytesArray[i] = new BytesArray(sources[i].getBytes(StandardCharsets.UTF_8));
            requests[i] = new IndexRequest("test-index").id("d" + i).source(sourceBytesArray[i], XContentType.JSON);
        }
        final MappingLookup mappingLookup = mapperService.mappingLookup();
        final IndexSettings indexSettings = mapperService.getIndexSettings();
        try (
            BatchMappingContext ctx = new BatchMappingContext(
                EngineTestCase.initFromRequests(requests),
                mappingLookup,
                indexSettings,
                new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY))
            );
            EscfBatch escfBatch = EscfEncoder.encode(Arrays.asList(sourceBytesArray), XContentType.JSON)
        ) {
            final org.elasticsearch.sourcebatch.SourceSchema schema = escfBatch.schema();
            for (int c = 0; c < schema.leafCount(); c++) {
                final String path = schema.getFullPath(c);
                if (path.equals(field) == false) {
                    continue;
                }
                final org.elasticsearch.index.mapper.Mapper mapper = mappingLookup.getMapper(path);
                if (mapper instanceof org.elasticsearch.index.mapper.FieldMapper fm) {
                    fm.mapColumnBatch(ctx, escfBatch.column(c));
                }
            }
            assertions.accept(ctx.columns());
        }
    }

    public void testColumnBatchNgramWrappingShape() throws Exception {
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService ms = createMapperService(columnarSettings, fieldMapping(b -> b.field("type", "wildcard")));

        final String value = "hello";
        final byte[] expectedNgram = ("\0" + value + "\0\0").getBytes(StandardCharsets.UTF_8);

        withColumnBatch(ms, "field", columns -> {
            boolean foundNgram = false;
            List<String> payloadSlots = null;
            boolean foundCounts = false;

            for (Column col : columns.toColumnBatch().columns()) {
                if (col instanceof BinaryColumn binCol) {
                    ObjectTupleCursor<BytesRef> cursor = binCol.tuples();
                    if (cursor.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                        BytesRef val = cursor.value();
                        if (Arrays.equals(Arrays.copyOfRange(val.bytes, val.offset, val.offset + val.length), expectedNgram)) {
                            foundNgram = true;
                        } else {
                            payloadSlots = decodePayload(val);
                        }
                    }
                } else if (col instanceof LongColumn && col.name().endsWith(".counts")) {
                    foundCounts = true;
                }
            }

            assertTrue(
                "ngram terms column must carry \\0-wrapped bytes (" + new String(expectedNgram, StandardCharsets.UTF_8) + ")",
                foundNgram
            );
            assertEquals("dv column must carry the value as a one-slot ColumNAR payload", List.of(value), payloadSlots);
            assertFalse("a ColumNAR payload carries its own count, so no counts companion is written", foundCounts);
        }, "{\"field\":\"" + value + "\"}");
    }

    public void testColumnBatchMultiValueArrayOrderShape() throws Exception {
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService ms = createMapperService(columnarSettings, fieldMapping(b -> b.field("type", "wildcard")));

        withColumnBatch(ms, "field", columns -> {
            List<String> payloadSlots = null;
            boolean foundCounts = false;

            for (Column col : columns.toColumnBatch().columns()) {
                if (col instanceof LongColumn && col.name().endsWith(".counts")) {
                    foundCounts = true;
                } else if (col instanceof BinaryColumn binCol && col.name().equals("field")) {
                    ObjectTupleCursor<BytesRef> cursor = binCol.tuples();
                    if (cursor.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                        BytesRef val = cursor.value();
                        // The ngram column holds \0-wrapped values; the payload does not.
                        if (val.bytes[val.offset] != 0) {
                            payloadSlots = decodePayload(val);
                        }
                    }
                }
            }

            assertEquals("payload must keep both slots in document order", List.of("ab", "cd"), payloadSlots);
            assertFalse("a ColumNAR payload carries its own count, so no counts companion is written", foundCounts);
        }, "{\"field\":[\"ab\",\"cd\"]}");
    }

    public void testColumnBatchNgramWrappingShapeBeforeWildcardPayload() throws Exception {
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService ms = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_WILDCARD_PAYLOAD),
            columnarSettings,
            fieldMapping(b -> b.field("type", "wildcard"))
        );

        final String value = "hello";
        final byte[] expectedNgram = ("\0" + value + "\0\0").getBytes(StandardCharsets.UTF_8);
        final byte[] expectedDv = value.getBytes(StandardCharsets.UTF_8);

        withColumnBatch(ms, "field", columns -> {
            boolean foundNgram = false;
            boolean foundDv = false;
            long dvCount = -1;

            for (Column col : columns.toColumnBatch().columns()) {
                if (col instanceof BinaryColumn binCol) {
                    ObjectTupleCursor<BytesRef> cursor = binCol.tuples();
                    if (cursor.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                        BytesRef val = cursor.value();
                        byte[] colBytes = Arrays.copyOfRange(val.bytes, val.offset, val.offset + val.length);
                        if (Arrays.equals(colBytes, expectedNgram)) {
                            foundNgram = true;
                        } else if (Arrays.equals(colBytes, expectedDv)) {
                            foundDv = true;
                        }
                    }
                } else if (col instanceof LongColumn longCol && col.name().endsWith(".counts")) {
                    LongTupleCursor cursor = longCol.tuples();
                    if (cursor.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                        dvCount = cursor.longValue();
                    }
                }
            }

            assertTrue(
                "ngram terms column must carry \\0-wrapped bytes (" + new String(expectedNgram, StandardCharsets.UTF_8) + ")",
                foundNgram
            );
            assertTrue("dv column must carry raw UTF-8 bytes (" + value + ")", foundDv);
            assertEquals("counts companion must reflect 1 slot for a single-value doc", 1L, dvCount);
        }, "{\"field\":\"" + value + "\"}");
    }

    public void testColumnBatchMultiValueArrayOrderShapeBeforeWildcardPayload() throws Exception {
        Settings columnarSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService ms = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_WILDCARD_PAYLOAD),
            columnarSettings,
            fieldMapping(b -> b.field("type", "wildcard"))
        );

        withColumnBatch(ms, "field", columns -> {
            long dvCount = -1;
            boolean foundMultiSlotBlob = false;

            for (Column col : columns.toColumnBatch().columns()) {
                if (col instanceof LongColumn longCol && col.name().endsWith(".counts")) {
                    LongTupleCursor cursor = longCol.tuples();
                    if (cursor.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                        dvCount = cursor.longValue();
                    }
                } else if (col instanceof BinaryColumn binCol && col.name().equals("field")) {
                    ObjectTupleCursor<BytesRef> cursor = binCol.tuples();
                    if (cursor.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                        BytesRef val = cursor.value();
                        if (val.length > 0 && val.bytes[val.offset] == 3) {
                            foundMultiSlotBlob = true;
                        }
                    }
                }
            }

            assertEquals("counts must be 2 for two non-null slots", 2L, dvCount);
            assertTrue("binary dv blob must use [len+1][val] multi-slot framing for two values", foundMultiSlotBlob);
        }, "{\"field\":[\"ab\",\"cd\"]}");
    }

    private static List<String> decodePayload(BytesRef payload) throws IOException {
        StringBinaryPayload.Decoder decoder = new StringBinaryPayload.Decoder();
        int slots = decoder.reset(payload);
        List<String> values = new ArrayList<>();
        for (int i = 0; i < slots; i++) {
            BytesRef slot = decoder.next();
            values.add(slot == null ? null : slot.utf8ToString());
        }
        return values;
    }
}
