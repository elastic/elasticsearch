/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.fetch;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHitRamUsageEstimator;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.equalTo;

public class FetchSearchResultTests extends ESTestCase {

    public void testClearLastChunkBytesReleasesTheBytesAndResetsTheLastChunk() {
        FetchSearchResult result = new FetchSearchResult(
            new ShardSearchContextId("test", 1L),
            new SearchShardTarget("node", new ShardId(new Index("idx", "uuid"), 0), null)
        );
        try {
            AtomicBoolean released = new AtomicBoolean();
            result.setLastChunkBytes(new ReleasableBytesReference(new BytesArray(new byte[] { 1, 2, 3 }), () -> released.set(true)), 1);
            result.setLastChunkSequenceStart(0L);

            result.clearLastChunkBytes();

            assertTrue("the bytes should be released immediately", released.get());
            assertNull(result.getLastChunkBytes());
            assertThat(result.getLastChunkHitCount(), equalTo(0));
            assertThat(result.getLastChunkSequenceStart(), equalTo(-1L));
        } finally {
            result.decRef();
        }
    }

    public void testTakenOverChargeIsReleasedOnDecRef() {
        Settings settings = Settings.builder().put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false).build();
        CircuitBreaker breaker = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            settings,
            List.of(),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        ).getBreaker(CircuitBreaker.REQUEST);
        FetchSearchResult result = new FetchSearchResult();
        SearchHit hit = new SearchHit(0).sourceRef(new BytesArray(randomAlphaOfLength(between(1, 1000))));
        result.shardResult(new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1.0F), null);
        long shardCharge = hit.rawSourceLength();
        breaker.addEstimateBytesAndMaybeBreak(shardCharge, "fetch");
        result.setSearchHitsSizeBytes(shardCharge, breaker);
        try {
            assertTrue(result.takeOverShardCharge(breaker, "fetch[coordinator]"));
            long charged = shardCharge + SearchHitRamUsageEstimator.estimateNotChargedByFetch(hit);
            assertThat(breaker.getUsed(), equalTo(charged));
            assertTrue("the coordinator holds the charge", result.takeOverShardCharge(breaker, "fetch[coordinator]"));
            assertThat("a charge is taken over once", breaker.getUsed(), equalTo(charged));

            result.releaseCircuitBreakerBytes();
            assertThat("the shard must leave the charge to the coordinator", breaker.getUsed(), equalTo(charged));
        } finally {
            // A search that fails before its fetch phase drops the result without reserving it.
            result.decRef();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }
}
