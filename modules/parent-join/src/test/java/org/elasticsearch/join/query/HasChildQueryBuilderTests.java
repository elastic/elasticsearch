/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.join.query;

import com.carrotsearch.randomizedtesting.generators.RandomPicks;

import org.apache.lucene.document.Field.Store;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.search.similarities.PerFieldSimilarityWrapper;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.LongBitSet;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.query.IdsQueryBuilder;
import org.elasticsearch.index.query.InnerHitBuilder;
import org.elasticsearch.index.query.InnerHitContextBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.index.query.WrapperQueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.similarity.SimilarityService;
import org.elasticsearch.join.ParentJoinPlugin;
import org.elasticsearch.join.mapper.Joiner;
import org.elasticsearch.join.query.HasChildQueryBuilder.LateParsingQuery;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.AbstractQueryTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.elasticsearch.join.query.JoinQueryBuilders.hasChildQuery;
import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class HasChildQueryBuilderTests extends AbstractQueryTestCase<HasChildQueryBuilder> {

    private static final String TYPE = "_doc";
    private static final String PARENT_DOC = "parent";
    private static final String CHILD_DOC = "child";

    private static String similarity;

    boolean requiresRewrite = false;

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return Arrays.asList(ParentJoinPlugin.class);
    }

    @Override
    protected void initializeAdditionalMappings(MapperService mapperService) throws IOException {
        similarity = randomFrom("boolean", "BM25");
        XContentBuilder mapping = jsonBuilder().startObject()
            .startObject("_doc")
            .startObject("properties")
            .startObject("join_field")
            .field("type", "join")
            .startObject("relations")
            .field(PARENT_DOC, CHILD_DOC)
            .endObject()
            .endObject()
            .startObject(TEXT_FIELD_NAME)
            .field("type", "text")
            .endObject()
            .startObject(KEYWORD_FIELD_NAME)
            .field("type", "keyword")
            .endObject()
            .startObject(INT_FIELD_NAME)
            .field("type", "integer")
            .endObject()
            .startObject(DOUBLE_FIELD_NAME)
            .field("type", "double")
            .endObject()
            .startObject(BOOLEAN_FIELD_NAME)
            .field("type", "boolean")
            .endObject()
            .startObject(DATE_FIELD_NAME)
            .field("type", "date")
            .endObject()
            .startObject(OBJECT_FIELD_NAME)
            .field("type", "object")
            .endObject()
            .startObject("custom_string")
            .field("type", "text")
            .field("similarity", similarity)
            .endObject()
            .endObject()
            .endObject()
            .endObject();

        mapperService.merge(TYPE, new CompressedXContent(Strings.toString(mapping)), MapperService.MergeReason.MAPPING_UPDATE);
    }

    /**
     * @return a {@link HasChildQueryBuilder} with random values all over the place
     */
    @Override
    protected HasChildQueryBuilder doCreateTestQueryBuilder() {
        int min = randomIntBetween(1, Integer.MAX_VALUE / 2);
        int max = randomIntBetween(min, Integer.MAX_VALUE);

        QueryBuilder innerQueryBuilder = new MatchAllQueryBuilder();
        if (randomBoolean()) {
            requiresRewrite = true;
            innerQueryBuilder = new WrapperQueryBuilder(innerQueryBuilder.toString());
        }

        HasChildQueryBuilder hqb = new HasChildQueryBuilder(
            CHILD_DOC,
            innerQueryBuilder,
            RandomPicks.randomFrom(random(), ScoreMode.values())
        );
        hqb.minMaxChildren(min, max);
        hqb.ignoreUnmapped(randomBoolean());
        if (randomBoolean()) {
            hqb.innerHit(
                new InnerHitBuilder().setName(randomAlphaOfLengthBetween(1, 10))
                    .setSize(randomIntBetween(0, 100))
                    .addSort(new FieldSortBuilder(KEYWORD_FIELD_NAME).order(SortOrder.ASC))
            );
        }
        return hqb;
    }

    @Override
    protected List<QueryBuilder> subQueriesHiddenFromVisit(QueryBuilder builder) {
        // the inner query is built when the query is built, but LateParsingQuery is a leaf that hides it from the visitor
        return builder instanceof HasChildQueryBuilder q ? List.of(q.query()) : List.of();
    }

    @Override
    protected HasChildQueryBuilder createQueryWithInnerQuery(QueryBuilder queryBuilder) {
        return new HasChildQueryBuilder(CHILD_DOC, queryBuilder, ScoreMode.None);
    }

    @Override
    protected void doAssertLuceneQuery(HasChildQueryBuilder queryBuilder, Query query, SearchExecutionContext context) throws IOException {
        assertThat(query, instanceOf(LateParsingQuery.class));
        LateParsingQuery lpq = (LateParsingQuery) query;
        assertEquals(queryBuilder.minChildren(), lpq.getMinChildren());
        assertEquals(queryBuilder.maxChildren(), lpq.getMaxChildren());
        assertEquals(queryBuilder.scoreMode(), lpq.getScoreMode()); // WTF is this why do we have two?
        if (queryBuilder.innerHit() != null) {
            // have to rewrite again because the provided queryBuilder hasn't been rewritten (directly returned from
            // doCreateTestQueryBuilder)
            queryBuilder = (HasChildQueryBuilder) queryBuilder.rewrite(context);
            Map<String, InnerHitContextBuilder> innerHitBuilders = new HashMap<>();
            InnerHitContextBuilder.extractInnerHits(queryBuilder, innerHitBuilders);
            assertTrue(innerHitBuilders.containsKey(queryBuilder.innerHit().getName()));
            InnerHitContextBuilder innerHits = innerHitBuilders.get(queryBuilder.innerHit().getName());
            assertEquals(innerHits.innerHitBuilder(), queryBuilder.innerHit());
        }
    }

    /**
     * Test (de)serialization on all previous released versions
     */
    public void testSerializationBWC() throws IOException {
        for (TransportVersion version : TransportVersionUtils.allReleasedVersions()) {
            HasChildQueryBuilder testQuery = createTestQueryBuilder();
            assertSerialization(testQuery, version);
        }
    }

    public void testIllegalValues() {
        QueryBuilder query = new MatchAllQueryBuilder();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> hasChildQuery(null, query, ScoreMode.None));
        assertEquals("[has_child] requires 'type' field", e.getMessage());

        e = expectThrows(IllegalArgumentException.class, () -> hasChildQuery("foo", null, ScoreMode.None));
        assertEquals("[has_child] requires 'query' field", e.getMessage());

        e = expectThrows(IllegalArgumentException.class, () -> hasChildQuery("foo", query, null));
        assertEquals("[has_child] requires 'score_mode' field", e.getMessage());

        int positiveValue = randomIntBetween(0, Integer.MAX_VALUE);
        HasChildQueryBuilder foo = hasChildQuery("foo", query, ScoreMode.None); // all good
        e = expectThrows(IllegalArgumentException.class, () -> foo.minMaxChildren(randomIntBetween(Integer.MIN_VALUE, -1), positiveValue));
        assertEquals("[has_child] requires positive 'min_children' field", e.getMessage());

        e = expectThrows(IllegalArgumentException.class, () -> foo.minMaxChildren(positiveValue, randomIntBetween(Integer.MIN_VALUE, -1)));
        assertEquals("[has_child] requires positive 'max_children' field", e.getMessage());

        e = expectThrows(IllegalArgumentException.class, () -> foo.minMaxChildren(positiveValue, positiveValue - 10));
        assertEquals("[has_child] 'max_children' is less than 'min_children'", e.getMessage());
    }

    public void testFromJson() throws IOException {
        String query = """
            {
              "has_child" : {
                "query" : {
                  "range" : {
                    "mapped_string" : {
                      "gte" : "agJhRET",
                      "lte" : "zvqIq",
                      "boost" : 1.0
                    }
                  }
                },
                "type" : "child",
                "score_mode" : "avg",
                "min_children" : 883170873,
                "max_children" : 1217235442,
                "ignore_unmapped" : false,
                "boost" : 2.0,
                "_name" : "WNzYMJKRwePuRBh",
                "inner_hits" : {
                  "name" : "inner_hits_name",
                  "size" : 100,
                  "sort" : [ {
                    "mapped_string" : {
                      "order" : "asc"
                    }
                  } ]
                }
              }
            }""";
        HasChildQueryBuilder queryBuilder = (HasChildQueryBuilder) parseQuery(query);
        checkGeneratedJson(
            /*
             * Ignoring unmapped is the default and we don't dump it and can't
             * change it if we're going to use inner_hits.
             */
            query.replaceAll("\"ignore_unmapped\" : false,", ""),
            queryBuilder
        );
        assertEquals(query, queryBuilder.maxChildren(), 1217235442);
        assertEquals(query, queryBuilder.minChildren(), 883170873);
        assertEquals(query, queryBuilder.boost(), 2.0f, 0.0f);
        assertEquals(query, queryBuilder.queryName(), "WNzYMJKRwePuRBh");
        assertEquals(query, queryBuilder.childType(), "child");
        assertEquals(query, queryBuilder.scoreMode(), ScoreMode.Avg);
        assertNotNull(query, queryBuilder.innerHit());
        InnerHitBuilder expected = new InnerHitBuilder("child").setName("inner_hits_name")
            .setSize(100)
            .addSort(new FieldSortBuilder("mapped_string").order(SortOrder.ASC));
        assertEquals(query, queryBuilder.innerHit(), expected);
    }

    public void testParseDefaultsRemoved() throws IOException {
        String query = """
            {
              "has_child" : {
                "query" : {
                  "range" : {
                    "mapped_string" : {
                      "gte" : "agJhRET",
                      "lte" : "zvqIq",
                      "boost" : 1.0
                    }
                  }
                },
                "type" : "child",
                "score_mode" : "none",
                "min_children" : 1,
                "max_children" : MAX_CHILDREN,
                "ignore_unmapped" : false,
                "boost" : 1.0,
                "inner_hits" : {
                  "name" : "inner_hits_name",
                  "ignore_unmapped" : false,
                  "from" : 0,
                  "size" : 100,
                  "version" : false,
                  "seq_no_primary_term" : false,
                  "explain" : false,
                  "track_scores" : false,
                  "sort" : [ {
                    "mapped_string" : {
                      "order" : "asc"
                    }
                  } ]
                }
              }
            }""".replaceAll("MAX_CHILDREN", Integer.toString(Integer.MAX_VALUE));
        checkGeneratedJson("""
            {
              "has_child" : {
                "query" : {
                  "range" : {
                    "mapped_string" : {
                      "gte" : "agJhRET",
                      "lte" : "zvqIq",
                      "boost" : 1.0
                    }
                  }
                },
                "type" : "child",
                "inner_hits" : {
                  "name" : "inner_hits_name",
                  "size" : 100,
                  "sort" : [ {
                    "mapped_string" : {
                      "order" : "asc"
                    }
                  } ]
                }
              }
            }""", parseQuery(query));
    }

    public void testToQueryInnerQueryType() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext();
        HasChildQueryBuilder hasChildQueryBuilder = hasChildQuery(CHILD_DOC, new IdsQueryBuilder().addIds("id"), ScoreMode.None);
        Query query = hasChildQueryBuilder.toQuery(searchExecutionContext);
        assertLateParsingQuery(query, CHILD_DOC, "id");
    }

    static void assertLateParsingQuery(Query query, String type, String id) throws IOException {
        assertThat(query, instanceOf(LateParsingQuery.class));
        LateParsingQuery lateParsingQuery = (LateParsingQuery) query;
        assertThat(lateParsingQuery.getInnerQuery(), instanceOf(BooleanQuery.class));
        BooleanQuery booleanQuery = (BooleanQuery) lateParsingQuery.getInnerQuery();
        assertThat(booleanQuery.clauses().size(), equalTo(2));
        // check the inner ids query, we have to call rewrite to get to check the type it's executed against
        assertThat(booleanQuery.clauses().get(0).occur(), equalTo(BooleanClause.Occur.MUST));
        assertThat(booleanQuery.clauses().get(0).query(), instanceOf(TermInSetQuery.class));
        TermInSetQuery termsQuery = (TermInSetQuery) booleanQuery.clauses().get(0).query();
        assertEquals(new TermInSetQuery(IdFieldMapper.NAME, List.of(Uid.encodeId(id))), termsQuery);
        // check the type filter
        assertThat(booleanQuery.clauses().get(1).occur(), equalTo(BooleanClause.Occur.FILTER));
        assertEquals(new TermQuery(new Term("join_field", type)), booleanQuery.clauses().get(1).query());
    }

    @Override
    public void testMustRewrite() throws IOException {
        try {
            super.testMustRewrite();
        } catch (UnsupportedOperationException e) {
            if (requiresRewrite == false) {
                throw e;
            }
        }
    }

    public void testRewriteChargesJoinMemory() throws IOException {
        // more than one block of 4096 parents, so that a charge for a block the query never reaches shows up, and sometimes 4 or more,
        // so that a chunk of more than one block is charged ahead
        int parents = randomBoolean() ? randomIntBetween(4097, 12_288) : randomIntBetween(12_289, 20_000);
        withParentsAndChildren(parents, searcher -> {
            for (ScoreMode scoreMode : ScoreMode.values()) {
                // every parent, so every block of scores and counts
                QueryBuilder all = new MatchAllQueryBuilder();
                assertRewriteChargesJoin(searcher, hasChildQuery(CHILD_DOC, all, scoreMode), HasChildQueryBuilder.BREAKER_LABEL, true);
                assertRewriteChargesJoin(
                    searcher,
                    hasChildQuery(CHILD_DOC, all, scoreMode).minMaxChildren(randomIntBetween(1, 3), 5),
                    HasChildQueryBuilder.BREAKER_LABEL,
                    true
                );
                assertRewriteChargesJoin(
                    searcher,
                    hasChildQuery(CHILD_DOC, all, scoreMode).minMaxChildren(randomIntBetween(2, 3), Integer.MAX_VALUE),
                    HasChildQueryBuilder.BREAKER_LABEL,
                    true
                );
                // a single parent, so a single block of scores and counts
                QueryBuilder one = new IdsQueryBuilder().addIds("c" + randomIntBetween(1, parents - 1));
                assertRewriteChargesJoin(searcher, hasChildQuery(CHILD_DOC, one, scoreMode), HasChildQueryBuilder.BREAKER_LABEL, true);
                // many children of a single parent, still a single block
                QueryBuilder siblings = new IdsQueryBuilder().addIds(firstParentChildren());
                assertRewriteChargesJoin(searcher, hasChildQuery(CHILD_DOC, siblings, scoreMode), HasChildQueryBuilder.BREAKER_LABEL, true);
                // some parents, which may be charged a chunk of blocks ahead
                IdsQueryBuilder some = new IdsQueryBuilder();
                for (int i = between(1, 20); i > 0; i--) {
                    some.addIds("c" + randomIntBetween(0, parents - 1));
                }
                assertRewriteChargesJoin(searcher, hasChildQuery(CHILD_DOC, some, scoreMode), HasChildQueryBuilder.BREAKER_LABEL, false);
            }
        });
    }

    public void testRewriteReleasesUnreachedBlocks() throws IOException {
        // four blocks, of which the inner query reaches three, so the chunk charged on the third block also covers the fourth
        int parents = 4 * 4096;
        withParentsAndChildren(parents, searcher -> {
            // join values sort as bytes, so a parent's block follows from its rank
            List<String> byRank = IntStream.range(0, parents).mapToObj(p -> "p" + p).sorted().toList();
            IdsQueryBuilder threeBlocks = new IdsQueryBuilder();
            for (int rank : new int[] { 0, 4096, 8192 }) {
                threeBlocks.addIds("c" + byRank.get(rank).substring(1));
            }
            ScoreMode scoreMode = randomValueOtherThan(ScoreMode.None, () -> randomFrom(ScoreMode.values()));
            QueryBuilder query = hasChildQuery(CHILD_DOC, threeBlocks, scoreMode);
            long chargedBytes = assertRewriteChargesJoin(searcher, query, HasChildQueryBuilder.BREAKER_LABEL, false);
            // room for what the rewrite keeps charged, but not for the block charged ahead and released after
            CircuitBreaker justKept = createCircuitBreakerService(chargedBytes + "b");
            SearchExecutionContext justKeptContext = new SearchExecutionContext(createSearchExecutionContext(searcher), justKept);
            CircuitBreakingException e = expectThrows(
                CircuitBreakingException.class,
                () -> searcher.rewrite(query.toQuery(justKeptContext))
            );
            assertThat(e.getMessage(), containsString("data for [" + HasChildQueryBuilder.BREAKER_LABEL + "]"));
            justKeptContext.releaseQueryConstructionMemory();
            assertThat(justKept.getUsed(), equalTo(0L));
        });
    }

    public void testRewriteDoesNotChargeSearchesOfInnerQueryRewrite() throws IOException {
        int parents = randomIntBetween(4097, 20_000);
        withParentsAndChildren(parents, searcher -> {
            CircuitBreaker breaker = createCircuitBreakerService("100mb");
            SearchExecutionContext context = new SearchExecutionContext(createSearchExecutionContext(searcher), breaker);
            // matches a single child, so the join keeps a single block, but searches every document while it rewrites
            Query inner = new OnRewriteQuery(
                new TermQuery(new Term(IdFieldMapper.NAME, Uid.encodeId("c" + randomIntBetween(1, parents - 1)))),
                s -> s.search(Queries.ALL_DOCS_INSTANCE, s.getIndexReader().maxDoc())
            );
            Query query = lateParsingQuery(context, inner, randomValueOtherThan(ScoreMode.None, () -> randomFrom(ScoreMode.values())));
            Query join = searcher.rewrite(query);
            assertThat(breaker.getUsed(), equalTo(joinArrayBytes(join)));
            context.releaseQueryConstructionMemory();
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    public void testRewriteWithoutJoinValuesSkipsInnerQuery() throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            // no segment, a single one or several, none of them with join values
            for (int d = between(0, 10); d > 0; d--) {
                writer.addDocument(List.of(new StringField(IdFieldMapper.NAME, Uid.encodeId("d" + d), Store.NO)));
                if (randomBoolean()) {
                    writer.commit();
                }
            }
            try (DirectoryReader reader = ElasticsearchDirectoryReader.wrap(writer.getReader(), new ShardId("test", "_na_", 0))) {
                IndexSearcher searcher = new IndexSearcher(reader);
                CircuitBreaker breaker = createCircuitBreakerService("100mb");
                SearchExecutionContext context = new SearchExecutionContext(createSearchExecutionContext(searcher), breaker);
                Query inner = new OnRewriteQuery(
                    Queries.ALL_DOCS_INSTANCE,
                    s -> fail("the inner query is rewritten although nothing can match")
                );
                Query join = searcher.rewrite(lateParsingQuery(context, inner, randomFrom(ScoreMode.values())));
                assertThat(join, instanceOf(MatchNoDocsQuery.class));
                assertThat(breaker.getUsed(), equalTo(0L));
            }
        }
    }

    private static LateParsingQuery lateParsingQuery(SearchExecutionContext context, Query inner, ScoreMode scoreMode) {
        Joiner joiner = Joiner.getJoiner(context);
        String joinField = joiner.parentJoinField(CHILD_DOC);
        return new LateParsingQuery(
            joiner.parentFilter(CHILD_DOC, context),
            Queries.filtered(inner, joiner.filter(CHILD_DOC, context)),
            HasChildQueryBuilder.DEFAULT_MIN_CHILDREN,
            HasChildQueryBuilder.DEFAULT_MAX_CHILDREN,
            joinField,
            scoreMode,
            context.getForField(context.getFieldType(joinField), MappedFieldType.FielddataOperation.SEARCH),
            context.getSearchSimilarity(),
            context,
            HasChildQueryBuilder.BREAKER_LABEL
        );
    }

    /**
     * Runs {@code onRewrite} on the searcher it is rewritten with, and then rewrites to {@code query}. It lets a test search while
     * it rewrites, as a vector rescore does, without needing vectors in the test index, or check that it is not rewritten at all.
     */
    private static final class OnRewriteQuery extends Query {
        private final Query query;
        private final CheckedConsumer<IndexSearcher, IOException> onRewrite;

        OnRewriteQuery(Query query, CheckedConsumer<IndexSearcher, IOException> onRewrite) {
            this.query = query;
            this.onRewrite = onRewrite;
        }

        @Override
        public Query rewrite(IndexSearcher searcher) throws IOException {
            onRewrite.accept(searcher);
            return query;
        }

        @Override
        public String toString(String field) {
            return "on_rewrite(" + query.toString(field) + ")";
        }

        @Override
        public void visit(QueryVisitor visitor) {
            query.visit(visitor.getSubVisitor(BooleanClause.Occur.MUST, this));
        }

        @Override
        public boolean equals(Object o) {
            return sameClassAs(o) && query.equals(((OnRewriteQuery) o).query);
        }

        @Override
        public int hashCode() {
            return 31 * classHash() + query.hashCode();
        }
    }

    static long assertRewriteChargesJoin(IndexSearcher searcher, QueryBuilder queryBuilder, String label, boolean peakIsKept)
        throws IOException {
        CircuitBreaker breaker = createCircuitBreakerService("100mb");
        SearchExecutionContext context = new SearchExecutionContext(createSearchExecutionContext(searcher), breaker);
        Query query = queryBuilder.toQuery(context);
        long queryBytes = breaker.getUsed();
        Query join = searcher.rewrite(query);
        long joinBytes = breaker.getUsed() - queryBytes;
        long kept = joinArrayBytes(join);
        // the blocks charged ahead that the join never reached are released once it is done collecting
        assertThat(joinBytes, equalTo(kept));
        // as QueryRescorer#explain does for every hit
        assertSame(join, searcher.rewrite(query));
        assertThat(breaker.getUsed() - queryBytes, equalTo(joinBytes));
        context.releaseQueryConstructionMemory();
        assertThat(breaker.getUsed(), equalTo(0L));

        // the peak is what the join keeps when the inner query reaches one block or every block. Otherwise the blocks charged ahead in
        // chunks while the join collects stay within 2x, since after the first block a chunk is never larger than the blocks charged
        // before it
        long peakBytes = peakIsKept ? joinBytes : 2 * joinBytes;
        CircuitBreaker roomy = createCircuitBreakerService((queryBytes + peakBytes) + "b");
        SearchExecutionContext roomyContext = new SearchExecutionContext(createSearchExecutionContext(searcher), roomy);
        searcher.rewrite(queryBuilder.toQuery(roomyContext));
        assertThat(roomy.getUsed(), equalTo(queryBytes + joinBytes));
        roomyContext.releaseQueryConstructionMemory();
        assertThat(roomy.getUsed(), equalTo(0L));

        // one byte less room than the join keeps trips the rewrite
        CircuitBreaker tight = createCircuitBreakerService((queryBytes + joinBytes - 1) + "b");
        SearchExecutionContext tightContext = new SearchExecutionContext(createSearchExecutionContext(searcher), tight);
        Query tightQuery = queryBuilder.toQuery(tightContext);
        CircuitBreakingException e = expectThrows(CircuitBreakingException.class, () -> searcher.rewrite(tightQuery));
        assertThat(e.getMessage(), containsString("data for [" + label + "]"));
        tightContext.releaseQueryConstructionMemory();
        assertThat(tight.getUsed(), equalTo(0L));
        return queryBytes + joinBytes;
    }

    private static long joinArrayBytes(Query join) {
        // only the bit set and the blocks of scores and counts. The reader, the OrdinalMap and the inner queries are shared or charged
        // elsewhere, and the charge leaves out object headers.
        return RamUsageTester.ramUsed(join, new RamUsageTester.Accumulator() {
            @Override
            public long accumulateObject(Object o, long shallowSize, Map<Field, Object> fieldValues, Collection<Object> queue) {
                enqueueJoinState(fieldValues.values(), queue);
                return 0;
            }

            @Override
            public long accumulateArray(Object array, long shallowSize, List<Object> values, Collection<Object> queue) {
                // the default would queue every element, including JDK internals such as the locks held by the collector managers
                enqueueJoinState(values, queue);
                // the bits and the blocks, not the locks that guard them or the empty array of scores that a join without scores keeps
                Class<?> element = array.getClass().getComponentType();
                return (element.isPrimitive() || element.isArray()) && Array.getLength(array) > 0 ? shallowSize : 0;
            }
        });
    }

    private static void enqueueJoinState(Collection<Object> values, Collection<Object> queue) {
        for (Object value : values) {
            // skip the shared ScoreMode constant, which RamUsageTester sizes without asking the accumulator
            if (value != null
                && value instanceof Enum<?> == false
                && (value.getClass().isArray()
                    || value instanceof LongBitSet
                    || value.getClass().getPackageName().equals("org.apache.lucene.search.join"))) {
                queue.add(value);
            }
        }
    }

    static void withParentsAndChildren(int parents, CheckedConsumer<IndexSearcher, IOException> test) throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            for (int p = 0; p < parents; p++) {
                BytesRef parentId = new BytesRef("p" + p);
                writer.addDocument(
                    List.of(
                        new StringField(IdFieldMapper.NAME, Uid.encodeId("p" + p), Store.NO),
                        new StringField("join_field", PARENT_DOC, Store.NO),
                        new SortedDocValuesField("join_field#" + PARENT_DOC, parentId)
                    )
                );
                // the first parent has several children
                for (String childId : p == 0 ? firstParentChildren() : new String[] { "c" + p }) {
                    writer.addDocument(
                        List.of(
                            new StringField(IdFieldMapper.NAME, Uid.encodeId(childId), Store.NO),
                            new StringField("join_field", CHILD_DOC, Store.NO),
                            new SortedDocValuesField("join_field#" + PARENT_DOC, parentId)
                        )
                    );
                }
            }
            if (randomBoolean()) {
                // a single segment, which has no OrdinalMap
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = ElasticsearchDirectoryReader.wrap(writer.getReader(), new ShardId("test", "_na_", 0))) {
                test.accept(new IndexSearcher(reader));
            }
        }
    }

    private static String[] firstParentChildren() {
        return new String[] { "c0", "c0_1", "c0_2", "c0_3", "c0_4" };
    }

    public void testNonDefaultSimilarity() throws Exception {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext();
        HasChildQueryBuilder hasChildQueryBuilder = hasChildQuery(
            CHILD_DOC,
            new TermQueryBuilder("custom_string", "value"),
            ScoreMode.None
        );
        LateParsingQuery query = (LateParsingQuery) hasChildQueryBuilder.toQuery(searchExecutionContext);
        Similarity expected = SimilarityService.BUILT_IN.get(similarity).apply(Settings.EMPTY, IndexVersion.current(), null);
        Similarity fieldSim = ((PerFieldSimilarityWrapper) query.getSimilarity()).get("custom_string");
        assertThat(SimilarityService.unwrap(fieldSim), instanceOf(expected.getClass()));
    }

    public void testIgnoreUnmapped() throws IOException {
        final HasChildQueryBuilder queryBuilder = new HasChildQueryBuilder("unmapped", new MatchAllQueryBuilder(), ScoreMode.None);
        queryBuilder.innerHit(new InnerHitBuilder());
        assertFalse(queryBuilder.innerHit().isIgnoreUnmapped());
        queryBuilder.ignoreUnmapped(true);
        assertTrue(queryBuilder.innerHit().isIgnoreUnmapped());
        Query query = queryBuilder.toQuery(createSearchExecutionContext());
        assertThat(query, notNullValue());
        assertThat(query, instanceOf(MatchNoDocsQuery.class));

        final HasChildQueryBuilder failingQueryBuilder = new HasChildQueryBuilder("unmapped", new MatchAllQueryBuilder(), ScoreMode.None);
        failingQueryBuilder.innerHit(new InnerHitBuilder());
        assertFalse(failingQueryBuilder.innerHit().isIgnoreUnmapped());
        failingQueryBuilder.ignoreUnmapped(false);
        assertFalse(failingQueryBuilder.innerHit().isIgnoreUnmapped());
        QueryShardException e = expectThrows(QueryShardException.class, () -> failingQueryBuilder.toQuery(createSearchExecutionContext()));
        assertThat(
            e.getMessage(),
            containsString("[" + HasChildQueryBuilder.NAME + "] join field [join_field] doesn't hold [unmapped] as a child")
        );
    }

    public void testIgnoreUnmappedWithRewrite() throws IOException {
        // WrapperQueryBuilder makes sure we always rewrite
        final HasChildQueryBuilder queryBuilder = new HasChildQueryBuilder(
            "unmapped",
            new WrapperQueryBuilder(new MatchAllQueryBuilder().toString()),
            ScoreMode.None
        );
        queryBuilder.ignoreUnmapped(true);
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext();
        Query query = queryBuilder.rewrite(searchExecutionContext).toQuery(searchExecutionContext);
        assertThat(query, notNullValue());
        assertThat(query, instanceOf(MatchNoDocsQuery.class));
    }

    public void testExtractInnerHitBuildersWithDuplicate() {
        final HasChildQueryBuilder queryBuilder = new HasChildQueryBuilder(
            CHILD_DOC,
            new WrapperQueryBuilder(new MatchAllQueryBuilder().toString()),
            ScoreMode.None
        );
        queryBuilder.innerHit(new InnerHitBuilder("some_name"));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> InnerHitContextBuilder.extractInnerHits(queryBuilder, Collections.singletonMap("some_name", null))
        );
        assertEquals("[inner_hits] already contains an entry for key [some_name]", e.getMessage());
    }

    public void testDisallowExpensiveQueries() {
        SearchExecutionContext searchExecutionContext = mock(SearchExecutionContext.class);
        when(searchExecutionContext.allowExpensiveQueries()).thenReturn(false);

        HasChildQueryBuilder queryBuilder = hasChildQuery(CHILD_DOC, new TermQueryBuilder("custom_string", "value"), ScoreMode.None);
        ElasticsearchException e = expectThrows(ElasticsearchException.class, () -> queryBuilder.toQuery(searchExecutionContext));
        assertEquals("[joining] queries cannot be executed when 'search.allow_expensive_queries' is set to false.", e.getMessage());
    }
}
