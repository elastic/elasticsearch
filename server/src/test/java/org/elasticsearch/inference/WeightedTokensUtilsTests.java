/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.inference;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.vectors.SparseVectorFieldMapper.SparseVectorFieldType;
import org.elasticsearch.index.mapper.vectors.TokenPruningConfig;
import org.elasticsearch.index.query.SearchExecutionContext;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * The overloads of {@link WeightedTokensUtils} that take no search execution context build queries that score exactly as the queries
 * built with one.
 */
public class WeightedTokensUtilsTests extends MapperServiceTestCase {
    private static final Map<String, Float> COMMON_TOKENS = Map.of("common1", 0.1f, "common2", 0.2f);
    private static final Map<String, Float> MEDIUM_TOKENS = Map.of("medium1", 0.5f, "medium2", 0.25f);
    private static final Map<String, Float> RARE_TOKENS = Map.of("rare1", 0.9f, "rare2", 0.85f);
    private static final List<WeightedToken> QUERY_TOKENS = List.of(
        new WeightedToken("common1", 0.3f),
        new WeightedToken("common2", 0.4f),
        new WeightedToken("medium1", 0.5f),
        new WeightedToken("medium2", 0.6f),
        new WeightedToken("rare1", 0.7f),
        new WeightedToken("rare2", 0.8f),
        new WeightedToken("missing", 0.9f)
    );

    public void testAllTokens() throws IOException {
        withIndex((fieldType, context, reader) -> {
            Query withContext = WeightedTokensUtils.queryBuilderWithAllTokens("field", QUERY_TOKENS, fieldType, context);
            Query withoutContext = WeightedTokensUtils.queryBuilderWithAllTokens("field", QUERY_TOKENS, fieldType);
            assertSameQueryAndScores(withContext, withoutContext, reader);
        });
    }

    public void testPrunedTokens() throws IOException {
        List<TokenPruningConfig> configs = List.of(
            new TokenPruningConfig(),
            new TokenPruningConfig(1f, 0.5f, false),
            new TokenPruningConfig(1f, 0.5f, true)
        );
        withIndex((fieldType, context, reader) -> {
            for (TokenPruningConfig config : configs) {
                Query withContext = WeightedTokensUtils.queryBuilderWithPrunedTokens("field", config, QUERY_TOKENS, fieldType, context);
                Query withoutContext = WeightedTokensUtils.queryBuilderWithPrunedTokens(
                    "field",
                    config,
                    QUERY_TOKENS,
                    fieldType,
                    context.getIndexReader()
                );
                assertSameQueryAndScores(withContext, withoutContext, reader);
            }
        });
    }

    private void assertSameQueryAndScores(Query expected, Query actual, IndexSearcher searcher) throws IOException {
        assertThat(actual, equalTo(expected));
        ScoreDoc[] expectedHits = searcher.search(expected, 100).scoreDocs;
        ScoreDoc[] actualHits = searcher.search(actual, 100).scoreDocs;
        assertThat("the query matches documents", expectedHits.length, greaterThan(0));
        assertThat(actualHits.length, equalTo(expectedHits.length));
        for (int i = 0; i < expectedHits.length; i++) {
            assertThat(actualHits[i].doc, equalTo(expectedHits[i].doc));
            assertThat(actualHits[i].score, equalTo(expectedHits[i].score));
        }
    }

    private interface IndexTest {
        void run(SparseVectorFieldType fieldType, SearchExecutionContext context, IndexSearcher searcher) throws IOException;
    }

    private void withIndex(IndexTest test) throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "sparse_vector")));
        var mapper = mapperService.documentMapper();
        List<Map<String, Float>> docs = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            docs.add(COMMON_TOKENS);
        }
        for (int i = 0; i < 5; i++) {
            docs.add(MEDIUM_TOKENS);
        }
        docs.add(RARE_TOKENS);
        // Many unique tokens lower the average token frequency ratio, so that common tokens get pruned
        Map<String, Float> uniqueDoc = new TreeMap<>();
        for (int i = 0; i < 30; i++) {
            uniqueDoc.put("unique" + i, 0.5f);
        }
        docs.add(uniqueDoc);
        try (Directory directory = newDirectory(); RandomIndexWriter iw = new RandomIndexWriter(random(), directory)) {
            for (Map<String, Float> tokens : docs) {
                iw.addDocument(mapper.parse(source(b -> b.field("field", tokens))).rootDoc());
            }
            iw.commit();
            try (DirectoryReader reader = wrapInMockESDirectoryReader(iw.getReader())) {
                IndexSearcher searcher = newSearcher(reader);
                var fieldType = (SparseVectorFieldType) mapperService.fieldType("field");
                test.run(fieldType, createSearchExecutionContext(mapperService, searcher), searcher);
            }
        }
    }
}
