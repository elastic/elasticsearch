/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License 2.0.
 */

package org.elasticsearch.xpack.eql.execution.sample;

import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.SearchSortValues;
import org.elasticsearch.search.sort.ShardDocSortField;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.eql.action.EqlClusterShards;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse;
import org.elasticsearch.xpack.eql.action.EventDocReference;
import org.elasticsearch.xpack.eql.execution.search.FetchStepQueryClient;
import org.elasticsearch.xpack.eql.execution.sequence.SequenceKey;
import org.elasticsearch.xpack.eql.session.Payload;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.search.DocValueFormat.RAW;

public class SampleIteratorFetchTests extends ESTestCase {

    public void testAMissingFetchedHitDropsThatSampleAndReportsIt() {
        SearchHit keptA = new SearchHit(1, "a");
        SearchHit keptB = new SearchHit(2, "b");
        SearchHit dropped = new SearchHit(3, "c");
        Sample keep = sample("keep", null);
        Sample drop = sample("drop", "remote1");
        SampleIterator iterator = new SampleIterator(new FetchStepQueryClient(), List.of(), 10, null, NoopCircuitBreaker.INSTANCE, 1, true);

        Payload payload = iterator.samplesFromFetch(List.of(keep, drop), List.of(List.of(keptA, keptB), Arrays.asList(dropped, null)));

        assertEquals(1, payload.values().size());
        assertEquals(List.of("keep"), ((EqlSearchResponse.Sequence) payload.values().get(0)).joinKeys());
        assertEquals(1, payload.shardFailures().size());
        assertEquals("remote1", payload.shardFailures().get(0).shard().getClusterAlias());
        assertFalse(keptA.hasReferences());
        assertFalse(dropped.hasReferences());
    }

    public void testFetchedSamplesTakeTheChargeOfTheFetchedHits() {
        Releasable charge = () -> {};
        FetchStepQueryClient client = new FetchStepQueryClient() {
            @Override
            public Releasable takeFetchCharge() {
                return charge;
            }
        };
        SampleIterator iterator = new SampleIterator(client, List.of(), 10, null, NoopCircuitBreaker.INSTANCE, 1, true);

        Payload payload = iterator.samplesFromFetch(
            List.of(sample("keep", null)),
            List.of(List.of(new SearchHit(1, "a"), new SearchHit(2, "b")))
        );

        assertEquals(1, payload.values().size());
        assertSame(charge, payload.takeFetchCharge());
    }

    public void testAFetchFailureNextToADroppedSampleCountsAsOneFailedShard() {
        List<EqlClusterShards> counts = List.of(new EqlClusterShards("remote1", 2, 2, 0, 0));
        SearchShardTarget shard = new SearchShardTarget("n1", new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 0), "remote1");
        FetchStepQueryClient client = new FetchStepQueryClient(
            counts,
            List.of(new ShardSearchFailure(new IllegalStateException("lost"), shard))
        );
        SampleIterator iterator = new SampleIterator(client, List.of(), 10, null, NoopCircuitBreaker.INSTANCE, 1, true);

        Payload payload = iterator.samplesFromFetch(
            List.of(sample("keep", null), sample("drop", "remote1")),
            List.of(List.of(new SearchHit(1, "a"), new SearchHit(2, "b")), Arrays.asList(new SearchHit(3, "c"), null))
        );

        assertEquals(1, payload.values().size());
        assertEquals(2, payload.shardFailures().size());
        assertEquals(List.of(new EqlClusterShards("remote1", 2, 1, 0, 1)), payload.clusterShards());
    }

    public void testASampleOnAnExternalPointInTimeReferencesTheMatchedDocuments() {
        SearchHit first = sortedByShardDoc(hitIn("a", null), 7);
        SearchHit second = sortedByShardDoc(hitIn("b", null), 8);
        Sample sample;
        try {
            sample = new Sample(new SequenceKey("k"), List.of(first, second), true);
        } finally {
            first.decRef();
            second.decRef();
        }

        SamplePayload payload = new SamplePayload(List.of(sample), false, TimeValue.ZERO, List.of(), List.of());

        List<EqlSearchResponse.Event> events = payload.values().get(0).events();
        ShardId shardId = new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
        assertEquals(new EqlSearchResponse.Event("logs", "a", null, null, false, new EventDocReference(shardId, 7)), events.get(0));
        assertEquals(new EqlSearchResponse.Event("logs", "b", null, null, false, new EventDocReference(shardId, 8)), events.get(1));
    }

    public void testASampleHitNotSortedByShardDocHasNoReference() {
        SearchHit hit = hitIn("a", null);
        try {
            expectThrows(IllegalStateException.class, () -> new Sample(new SequenceKey("k"), List.of(hit), true));
        } finally {
            hit.decRef();
        }
    }

    private static SearchHit sortedByShardDoc(SearchHit hit, int doc) {
        long shardDoc = ShardDocSortField.encodeShardAndDoc(randomIntBetween(0, 10), doc);
        hit.sortValues(new SearchSortValues(new Object[] { shardDoc }, new DocValueFormat[] { RAW }));
        return hit;
    }

    private static Sample sample(String key, String secondHitCluster) {
        SearchHit first = hitIn(key, null);
        SearchHit second = hitIn(key + "-2", secondHitCluster);
        try {
            return new Sample(new SequenceKey(key), List.of(first, second));
        } finally {
            first.decRef();
            second.decRef();
        }
    }

    private static SearchHit hitIn(String id, String cluster) {
        SearchHit hit = new SearchHit(1, id);
        hit.shard(new SearchShardTarget("node", new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 0), cluster));
        return hit;
    }
}
