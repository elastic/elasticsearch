/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.retriever;

import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.VectorFormat;
import org.elasticsearch.core.Predicates;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.RandomQueryBuilder;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.collapse.CollapseBuilderTests;
import org.elasticsearch.search.searchafter.SearchAfterBuilderTests;
import org.elasticsearch.search.sort.NestedSortBuilder;
import org.elasticsearch.search.sort.SortBuilderTests;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.vectors.KnnVectorQueryBuilder;
import org.elasticsearch.test.AbstractXContentTestCase;
import org.elasticsearch.usage.SearchUsage;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;

public class StandardRetrieverBuilderParsingTests extends AbstractXContentTestCase<StandardRetrieverBuilder> {

    /**
     * Creates a random {@link StandardRetrieverBuilder}. The created instance
     * is not guaranteed to pass {@link SearchRequest} validation. This is purely
     * for x-content testing.
     */
    public static StandardRetrieverBuilder createRandomStandardRetrieverBuilder(
        BiFunction<XContent, BytesReference, XContentParser> createParser
    ) {
        try {
            StandardRetrieverBuilder standardRetrieverBuilder = new StandardRetrieverBuilder();

            if (randomBoolean()) {
                for (int i = 0; i < randomIntBetween(1, 3); ++i) {
                    standardRetrieverBuilder.getPreFilterQueryBuilders().add(RandomQueryBuilder.createQuery(random()));
                }
            }

            if (randomBoolean()) {
                standardRetrieverBuilder.queryBuilder = RandomQueryBuilder.createQuery(random());
            }

            if (randomBoolean()) {
                standardRetrieverBuilder.searchAfterBuilder = SearchAfterBuilderTests.randomJsonSearchFromBuilder(createParser);
            }

            if (randomBoolean()) {
                standardRetrieverBuilder.terminateAfter = randomNonNegativeInt();
            }

            if (randomBoolean()) {
                standardRetrieverBuilder.sortBuilders = SortBuilderTests.randomSortBuilderList(false);
            }

            if (randomBoolean()) {
                standardRetrieverBuilder.collapseBuilder = CollapseBuilderTests.randomCollapseBuilder(randomBoolean());
            }

            return standardRetrieverBuilder;
        } catch (IOException ioe) {
            throw new UncheckedIOException(ioe);
        }
    }

    @Override
    protected StandardRetrieverBuilder createTestInstance() {
        return createRandomStandardRetrieverBuilder((xContent, data) -> {
            try {
                return createParser(xContent, data);
            } catch (IOException ioe) {
                throw new UncheckedIOException(ioe);
            }
        });
    }

    @Override
    protected StandardRetrieverBuilder doParseInstance(XContentParser parser) throws IOException {
        return (StandardRetrieverBuilder) RetrieverBuilder.parseTopLevelRetrieverBuilder(
            parser,
            new RetrieverParserContext(new SearchUsage(), Predicates.never())
        );
    }

    @Override
    protected boolean supportsUnknownFields() {
        return false;
    }

    @Override
    protected String[] getShuffleFieldsExceptions() {
        // disable xcontent shuffling on the highlight builder
        return new String[] { "fields" };
    }

    @Override
    protected NamedXContentRegistry xContentRegistry() {
        return new NamedXContentRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedXContents());
    }

    public void testRewrite() throws IOException {
        for (int i = 0; i < 10; i++) {
            StandardRetrieverBuilder standardRetriever = createTestInstance();
            SearchSourceBuilder source = new SearchSourceBuilder().retriever(standardRetriever);
            QueryRewriteContext queryRewriteContext = mock(QueryRewriteContext.class);
            source = Rewriteable.rewrite(source, queryRewriteContext);
            assertNull(source.retriever());
            assertTrue(source.knnSearch().isEmpty());
            if (standardRetriever.queryBuilder != null) {
                assertNotNull(source.query());
                if (standardRetriever.preFilterQueryBuilders.size() > 0) {
                    if (source.query() instanceof MatchAllQueryBuilder == false
                        && source.query() instanceof MatchNoneQueryBuilder == false) {
                        assertThat(source.query(), instanceOf(BoolQueryBuilder.class));
                        BoolQueryBuilder bq = (BoolQueryBuilder) source.query();
                        assertFalse(bq.must().isEmpty());
                        assertThat(bq.must().size(), equalTo(1));
                        assertThat(bq.must().get(0), equalTo(standardRetriever.queryBuilder));
                        for (int j = 0; j < bq.filter().size(); j++) {
                            assertEqualQueryOrMatchAllNone(bq.filter().get(j), standardRetriever.preFilterQueryBuilders.get(j));
                        }
                    }
                } else {
                    assertEqualQueryOrMatchAllNone(source.query(), standardRetriever.queryBuilder);
                }
            } else if (standardRetriever.preFilterQueryBuilders.size() > 0) {
                if (source.query() instanceof MatchAllQueryBuilder == false && source.query() instanceof MatchNoneQueryBuilder == false) {
                    assertNotNull(source.query());
                    assertThat(source.query(), instanceOf(BoolQueryBuilder.class));
                    BoolQueryBuilder bq = (BoolQueryBuilder) source.query();
                    assertTrue(bq.must().isEmpty());
                    for (int j = 0; j < bq.filter().size(); j++) {
                        assertEqualQueryOrMatchAllNone(bq.filter().get(j), standardRetriever.preFilterQueryBuilders.get(j));
                    }
                }
            } else {
                assertNull(source.query());
            }
            if (standardRetriever.sortBuilders != null) {
                assertThat(source.sorts().size(), equalTo(standardRetriever.sortBuilders.size()));
            }
        }
    }

    public void testIsCompound() {
        StandardRetrieverBuilder standardRetriever = createTestInstance();
        assertFalse(standardRetriever.isCompound());
    }

    public void testTopDocsQuery() throws IOException {
        StandardRetrieverBuilder standardRetriever = createTestInstance();
        final int preFilters = standardRetriever.preFilterQueryBuilders.size();
        QueryBuilder topDocsQuery = standardRetriever.topDocsQuery();
        assertNotNull(topDocsQuery);
        if (preFilters > 0) {
            assertThat(topDocsQuery, instanceOf(BoolQueryBuilder.class));
            BoolQueryBuilder boolQuery = (BoolQueryBuilder) topDocsQuery;
            assertThat(boolQuery.filter().size(), equalTo(1 + preFilters));
            if (standardRetriever.queryBuilder != null) {
                assertThat(boolQuery.filter().get(0), instanceOf(standardRetriever.queryBuilder.getClass()));
            } else {
                assertThat(boolQuery.filter().get(0), instanceOf(MatchAllQueryBuilder.class));
            }
            for (int i = 0; i < preFilters; i++) {
                assertThat(boolQuery.filter().get(i + 1), instanceOf(standardRetriever.preFilterQueryBuilders.get(i).getClass()));
            }
        } else if (standardRetriever.queryBuilder != null) {
            assertThat(topDocsQuery, instanceOf(standardRetriever.queryBuilder.getClass()));
        } else {
            assertThat(topDocsQuery, instanceOf(MatchAllQueryBuilder.class));
        }
    }

    private static void assertEqualQueryOrMatchAllNone(QueryBuilder actual, QueryBuilder expected) {
        assertThat(actual, anyOf(instanceOf(MatchAllQueryBuilder.class), instanceOf(MatchNoneQueryBuilder.class), equalTo(expected)));
    }

    public void testSortNestedFilterUsesVectorFormatParams() throws IOException {
        var knn = new KnnVectorQueryBuilder("field", new float[] { 0.1f, 42.125f }, 5, 10, null, null, null);
        StandardRetrieverBuilder retriever = new StandardRetrieverBuilder();
        retriever.sortBuilders = List.of(SortBuilders.fieldSort("nested.f").setNestedSort(new NestedSortBuilder("nested").setFilter(knn)));
        var params = new ToXContent.MapParams(Map.of(VectorFormat.PARAM, "elided"));
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            retriever.toXContent(builder, params);
            String json = Strings.toString(builder);
            assertThat(json, not(containsString("42.125")));
            assertThat(json, containsString("\"filter\":{\"knn\":{"));
            assertThat(json, containsString("\"query_vector\":[]"));
        }
    }
}
