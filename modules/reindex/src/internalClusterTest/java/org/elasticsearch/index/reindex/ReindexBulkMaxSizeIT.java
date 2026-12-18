/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.reindex;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.reindex.ReindexSettings;
import org.elasticsearch.reindex.ReindexTestCase;
import org.elasticsearch.test.ESIntegTestCase;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1)
public class ReindexBulkMaxSizeIT extends ReindexTestCase {

    private static final int DOC_BYTES = 100_000;

    /**
     * Lowers the indexing pressure limit to 700 KB. A whole page of these docs (at least 800 KB) is over it, so only a page split into
     * 256 KB bulks gets through, and a job that doesn't split is rejected. A bulk of two docs peaks at about 600 KB, because its
     * coordinating bytes are still held when the primary adds its own.
     */
    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(IndexingPressure.MAX_INDEXING_BYTES.getKey(), "700kb")
            .build();
    }

    public void testUpdateByQueryWritesEveryDocWhenPagesAreSplit() throws Exception {
        final int numDocs = between(8, 20);
        indexLargeDocs("source", numDocs);
        setBulkMaxSize("256kb");

        final var response = updateByQuery().source("source").get();

        assertThat(response.getBulkFailures(), empty());
        assertThat(response.getUpdated(), equalTo((long) numDocs));
        assertThat(response.getBatches(), equalTo(1));
        assertRequestBreakerIsReleased();
    }

    public void testReindexWritesEveryDocWhenPagesAreSplit() throws Exception {
        final int numDocs = between(8, 20);
        indexLargeDocs("source", numDocs);
        setBulkMaxSize("256kb");

        final var response = reindex().source("source").destination("dest").get();

        assertThat(response.getBulkFailures(), empty());
        assertThat(response.getCreated(), equalTo((long) numDocs));
        assertThat(response.getBatches(), equalTo(1));
        assertRequestBreakerIsReleased();
    }

    private void indexLargeDocs(String index, int numDocs) {
        for (int i = 0; i < numDocs; i++) {
            prepareIndex(index).setId(Integer.toString(i)).setSource("data", randomAlphaOfLength(DOC_BYTES)).get();
        }
        refresh(index);
    }

    private void setBulkMaxSize(String size) {
        updateClusterSettings(Settings.builder().put(ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey(), size));
    }

    private void assertRequestBreakerIsReleased() throws Exception {
        assertBusy(() -> {
            for (String node : internalCluster().getNodeNames()) {
                final var breaker = internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST);
                assertThat("request breaker on " + node, breaker.getUsed(), equalTo(0L));
            }
        });
    }
}
