/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.vectors;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * Integration tests for deep pagination (from &gt; 0) with the top-level knn search section.
 *
 * <p>The DFS-phase coordinator merge used to truncate the merged kNN universe back to {@code k},
 * which made pages beyond {@code k} come back empty even though every shard had delivered its own
 * top-k candidates. The merge now keeps the universe deep enough to serve the requested
 * {@code from + size} window, aligning the section knn path with the query-time knn path
 * (which already collects from+size hits per shard).
 */
public class KnnSearchFromPaginationIT extends ESIntegTestCase {

    private static final String INDEX = "knn_from_pagination";
    private static final String VECTOR_FIELD = "vector";
    private static final int SHARDS = 2;
    private static final int DIMS = 3;
    private static final int K = 4;
    private static final int NUM_CANDIDATES = 30;
    private static final int DOC_COUNT = 30;

    @Override
    public Settings indexSettings() {
        return Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, SHARDS)
            .build();
    }

    public void testFromBeyondKReturnsRequestedPage() throws IOException {
        setUpIndexAndDocs();
        // window [4, 6): docs 25 and 24 by descending dot-product score -- both beyond the
        // top-k universe (k=4), which used to come back empty before the merge was made
        // from-aware
        List<String> expected = List.of("25", "24");
        assertPage(4, 2, expected);
    }

    public void testFromZeroUnchanged() throws IOException {
        setUpIndexAndDocs();
        // from=0 keeps the official semantics: top-2 of the top-k universe
        assertPage(0, 2, List.of("29", "28"));
    }

    private void assertPage(int from, int size, List<String> expectedIds) {
        SearchSourceBuilder source = new SearchSourceBuilder().from(from).size(size).knnSearch(
            List.of(new KnnSearchBuilder(VECTOR_FIELD, new float[] { 3f, 0f, 0f }, K, NUM_CANDIDATES, null, null, null))
        );
        SearchResponse response = client().prepareSearch(INDEX).setSource(source).get();
        try {
            SearchHit[] hits = response.getHits().getHits();
            assertEquals(expectedIds.size(), hits.length);
            List<String> actual = new ArrayList<>();
            for (SearchHit hit : hits) {
                actual.add(hit.getId());
            }
            assertThat(actual, equalTo(expectedIds));
        } finally {
            response.decRef();
        }
    }

    private void setUpIndexAndDocs() throws IOException {
        XContentBuilder mapping = XContentFactory.jsonBuilder()
            .startObject()
            .startObject("properties")
            .startObject(VECTOR_FIELD)
            .field("type", "dense_vector")
            .field("dims", DIMS)
            .field("index", true)
            .field("similarity", "l2_norm")
            .startObject("index_options")
            .field("type", "flat")
            .endObject()
            .endObject()
            .endObject()
            .endObject();
        prepareCreate(INDEX).setMapping(mapping).get();
        ensureGreen(INDEX);
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < DOC_COUNT; i++) {
            // doc i is closest to the query by l2 distance in descending i order; num_candidates
            // >= doc count makes the per-shard search exhaustive and the global ordering deterministic
            bulk.add(
                client().prepareIndex(INDEX).setId(String.valueOf(i)).setSource(
                    XContentFactory.jsonBuilder().startObject().field(VECTOR_FIELD, new float[] { (float) (0.1 * i), 0f, 0f }).endObject()
                )
            );
        }
        var bulkResponse = bulk.get();
        if (bulkResponse.hasFailures()) {
            fail("bulk indexing failed: " + bulkResponse.buildFailureMessage());
        }
        client().admin().indices().prepareRefresh(INDEX).get();
    }
}
