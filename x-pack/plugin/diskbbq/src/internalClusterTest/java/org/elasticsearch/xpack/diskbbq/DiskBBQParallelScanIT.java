/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.diskbbq;

import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.test.ESIntegTestCase;
import org.junit.Before;

import java.util.Collection;
import java.util.List;

import static org.elasticsearch.license.DiskBBQLicensingIT.enableLicensing;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;

/**
 * DiskBBQ's parallel scan in a node, set up so that the segment searched can be split: it holds many posting lists, and parts may
 * score a single vector. A response does not say whether a leaf was split; {@code IVFParallelScanTests} checks that leaves split,
 * and that their hits are at least as good as those of a search without the scan.
 */
@LuceneTestCase.SuppressCodecs("*")
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class DiskBBQParallelScanIT extends ESIntegTestCase {

    private static final int DIMS = 16;

    @Before
    public void resetLicensing() {
        enableLicensing();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(LocalStateDiskBBQ.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(SearchService.IVF_PARALLEL_SCAN_ENABLED.getKey(), true)
            .put(SearchService.IVF_PARALLEL_SCAN_MIN_VECTORS_TO_SCORE_PER_PART.getKey(), 1)
            .build();
    }

    public void testSearchOfASplitSegment() {
        assertAcked(prepareCreate("index").setSettings(indexSettings(1, 0)).setMapping("""
            {
              "properties": {
                "vector": {
                  "type": "dense_vector",
                  "dims": 16,
                  "similarity": "l2_norm",
                  "index_options": { "type": "bbq_disk", "cluster_size": 64 }
                }
              }
            }"""));
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 2_000; i++) {
            bulk.add(prepareIndex("index").setSource("vector", randomVector()));
        }
        assertNoFailures(bulk.get());
        assertNoFailures(indicesAdmin().prepareForceMerge("index").setMaxNumSegments(1).get());
        refresh("index");

        for (int q = 0; q < 10; q++) {
            int k = randomIntBetween(1, 50);
            Float visitPercentage = randomBoolean() ? null : randomFrom(5f, 50f);
            KnnSearchBuilder knn = new KnnSearchBuilder("vector", randomVector(), k, 2 * k, visitPercentage, null, null);
            assertResponse(prepareSearch("index").setKnnSearch(List.of(knn)).setSize(k), response -> {
                assertNoFailures(response);
                assertEquals(k, response.getHits().getHits().length);
            });
        }
    }

    private static float[] randomVector() {
        float[] vector = new float[DIMS];
        for (int i = 0; i < DIMS; i++) {
            vector[i] = randomFloat();
        }
        return vector;
    }
}
