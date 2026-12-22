/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.knneval;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.functionscore.FunctionScoreQueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.vectors.ExactKnnQueryBuilder;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.test.ESTestCase;

import java.util.List;

import static org.hamcrest.Matchers.instanceOf;

public class KnnEvalSearchesTests extends ESTestCase {

    private static final int K = 5;

    public void testSampledQueryIdsUseIndexQualifiedDocumentKeys() {
        SearchHit[] hits = new SearchHit[] { searchHit(0, "index-a", "q", 2), searchHit(1, "index-b", "q", 1) };
        for (SearchHit hit : hits) {
            hit.setDocumentField(new DocumentField("emb", List.of(1.0f, 2.0f)));
        }
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 2);
        SearchResponse searchResponse = SearchResponseUtils.successfulResponse(searchHits);
        searchHits.decRef();
        try {
            assertEquals(
                List.of("index-a/q", "index-b/q"),
                KnnEvalSearches.extractSampledQueries(searchResponse, "emb").stream().map(KnnEvalQuery::getId).toList()
            );
        } finally {
            searchResponse.decRef();
        }
    }

    public void testSampleRequestOnlyMatchesDocumentsWithTheVectorField() {
        KnnEvalSample sample = new KnnEvalSample(10, 42);
        KnnEvalSpec spec = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.DocsSource(sample),
            new KnnEvalSettings(100.0f, null, null, false),
            List.of(new KnnEvalSettings(5.0f, null, null, false))
        );

        SearchRequest request = KnnEvalSearches.buildSampleRequest(spec, sample, new BytesArray("test-pit"));

        assertThat(request.source().query(), instanceOf(FunctionScoreQueryBuilder.class));
        assertEquals(QueryBuilders.existsQuery("emb"), ((FunctionScoreQueryBuilder) request.source().query()).query());
        assertEquals(sample.getSize(), request.source().size());
        assertEquals("emb", request.source().fetchFields().getFirst().field);
        assertEquals("array", request.source().fetchFields().getFirst().format);
    }

    /** A sampled query spends one hit and one candidate on its own document, so both grow by one. */
    public void testSampledQuerySearchesOneExtraCandidate() {
        KnnEvalSettings settings = new KnnEvalSettings(5.0f, 50, null, false);
        KnnEvalSpec spec = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.DocsSource(new KnnEvalSample(10, null)),
            settings,
            List.of(settings)
        );
        KnnEvalQuery query = new KnnEvalQuery("q0", VectorData.fromFloats(new float[] { 0 }));
        BytesReference pit = new BytesArray("test-pit");

        KnnSearchBuilder supplied = KnnEvalSearches.buildSearch(spec, query, settings, K, pit).source().knnSearch().get(0);
        assertEquals(K, supplied.k());
        assertEquals(50, supplied.getNumCands());

        KnnSearchBuilder sampled = KnnEvalSearches.buildSearch(spec, query, settings, K + 1, pit).source().knnSearch().get(0);
        assertEquals(K + 1, sampled.k());
        assertEquals(51, sampled.getNumCands());
    }

    /** A dropped shard would change the corpus recall describes, so partial results are refused. */
    public void testEverySearchRefusesPartialResults() {
        KnnEvalSample sample = new KnnEvalSample(10, 42);
        KnnEvalSpec approximate = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.DocsSource(sample),
            new KnnEvalSettings(100.0f, null, null, false),
            List.of(new KnnEvalSettings(5.0f, null, null, false))
        );
        KnnEvalQuery query = new KnnEvalQuery("q0", VectorData.fromFloats(new float[] { 0 }));
        BytesReference pit = new BytesArray("test-pit");

        assertFalse(KnnEvalSearches.buildSampleRequest(approximate, sample, pit).allowPartialSearchResults());
        assertFalse(KnnEvalSearches.buildVectorCountRequest(approximate, pit).allowPartialSearchResults());
        assertFalse(KnnEvalSearches.buildSearch(approximate, query, approximate.getBaseline(), K, pit).allowPartialSearchResults());
        KnnEvalSpec exact = specWithBaseline(new KnnEvalSettings(null, null, null, true));
        assertFalse(KnnEvalSearches.buildSearch(exact, query, exact.getBaseline(), K, pit).allowPartialSearchResults());
    }

    /** Recall on filtered production queries needs the filter on every search, and on the documents sampled as queries. */
    public void testFilterAppliesToEverySearch() {
        QueryBuilder filter = QueryBuilders.termQuery("tenant", "acme");
        KnnEvalSample sample = new KnnEvalSample(10, 42);
        KnnEvalSettings approximate = new KnnEvalSettings(100.0f, null, null, false);
        KnnEvalSettings exact = new KnnEvalSettings(null, null, null, true);
        List<KnnEvalSettings> candidates = List.of(new KnnEvalSettings(5.0f, null, null, false));
        KnnEvalSpec approximateSpec = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.DocsSource(sample),
            approximate,
            candidates,
            false,
            filter
        );
        KnnEvalSpec exactSpec = new KnnEvalSpec("emb", K, new KnnEvalQuerySource.DocsSource(sample), exact, candidates, true, filter);
        KnnEvalQuery query = new KnnEvalQuery("q0", VectorData.fromFloats(new float[] { 0 }));
        BytesReference pit = new BytesArray("test-pit");
        // the exists clause scores, which keeps the sample's random score from being multiplied by zero
        QueryBuilder filteredVectorDocs = QueryBuilders.boolQuery().must(QueryBuilders.existsQuery("emb")).filter(filter);

        SearchRequest sampleRequest = KnnEvalSearches.buildSampleRequest(approximateSpec, sample, pit);
        assertEquals(filteredVectorDocs, ((FunctionScoreQueryBuilder) sampleRequest.source().query()).query());
        assertEquals(filteredVectorDocs, KnnEvalSearches.buildVectorCountRequest(exactSpec, pit).source().query());

        KnnSearchBuilder knn = KnnEvalSearches.buildSearch(approximateSpec, query, approximate, K, pit).source().knnSearch().get(0);
        assertEquals(List.of(filter), knn.getFilterQueries());

        QueryBuilder exactQuery = KnnEvalSearches.buildSearch(exactSpec, query, exact, K, pit).source().query();
        assertThat(exactQuery, instanceOf(BoolQueryBuilder.class));
        assertEquals(List.of(filter), ((BoolQueryBuilder) exactQuery).filter());
        assertThat(((BoolQueryBuilder) exactQuery).must().getFirst(), instanceOf(ExactKnnQueryBuilder.class));
    }

    public void testVectorCountRequestUsesThePointInTime() {
        KnnEvalSpec spec = specWithBaseline(new KnnEvalSettings(null, null, null, true));

        SearchRequest request = KnnEvalSearches.buildVectorCountRequest(spec, new BytesArray("test-pit"));

        assertEquals(QueryBuilders.existsQuery("emb"), request.source().query());
        assertEquals(0, request.source().size());
        assertEquals(Integer.MAX_VALUE, (int) request.source().trackTotalHitsUpTo());
        assertEquals(new PointInTimeBuilder(new BytesArray("test-pit")), request.source().pointInTimeBuilder());
    }

    private static KnnEvalSpec specWithBaseline(KnnEvalSettings baseline) {
        return new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.VectorsSource(List.of(new KnnEvalQuery("q0", VectorData.fromFloats(new float[] { 0 })))),
            baseline,
            List.of(new KnnEvalSettings(5.0f, null, null, false)),
            baseline.isExact()
        );
    }

    private static SearchHit searchHit(int docId, String index, String id, float score) {
        SearchHit hit = new SearchHit(docId, id);
        hit.shard(new SearchShardTarget("node", new ShardId(index, "uuid", 0), null));
        hit.score(score);
        return hit;
    }
}
