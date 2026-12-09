/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License 2.0.
 */

package org.elasticsearch.xpack.eql.execution.sequence;

import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.SearchSortValues;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.ShardDocSortField;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.eql.action.EqlClusterShards;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse;
import org.elasticsearch.xpack.eql.action.EventDocReference;
import org.elasticsearch.xpack.eql.execution.assembler.BoxedQueryRequest;
import org.elasticsearch.xpack.eql.execution.assembler.SequenceCriterion;
import org.elasticsearch.xpack.eql.execution.search.FetchStepQueryClient;
import org.elasticsearch.xpack.eql.execution.search.HitReference;
import org.elasticsearch.xpack.eql.execution.search.Ordinal;
import org.elasticsearch.xpack.eql.execution.search.QueryClient;
import org.elasticsearch.xpack.eql.execution.search.Timestamp;
import org.elasticsearch.xpack.eql.session.Payload;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.index.query.QueryBuilders.matchAllQuery;
import static org.elasticsearch.search.DocValueFormat.RAW;

public class TumblingWindowFetchTests extends ESTestCase {

    private static final ShardId SHARD = new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 0);

    public void testAMissingEventStageIsKeptWhenEveryPositiveHitWasFetched() {
        Payload payload = window(new boolean[] { false, true, false }, false, true).sequencesFromFetch(
            completed(sequence("k", "1", "3")),
            List.of(List.of(new SearchHit(1, "e0"), new SearchHit(3, "e2")))
        );
        assertEquals(1, payload.values().size());
        assertEquals(0, payload.shardFailures().size());
        EqlSearchResponse.Sequence sequence = (EqlSearchResponse.Sequence) payload.values().get(0);
        assertEquals(3, sequence.events().size());
        assertFalse(sequence.events().get(0).missing());
        assertTrue(sequence.events().get(1).missing());
        assertFalse(sequence.events().get(2).missing());
    }

    public void testADescendingFetchDropsTheSequenceWhoseDocumentIsMissing() {
        Sequence early = sequence("early", "1", "2");
        Sequence late = sequence("late", "3", "4", "remote1:logs");
        Payload payload = window(new boolean[] { false, false }, true, true).sequencesFromFetch(
            completed(early, late),
            List.of(Arrays.asList(new SearchHit(1, "late"), null), List.of(new SearchHit(2, "early"), new SearchHit(3, "early-2")))
        );
        assertEquals(1, payload.values().size());
        assertEquals(List.of("early"), ((EqlSearchResponse.Sequence) payload.values().get(0)).joinKeys());
        assertEquals(1, payload.shardFailures().size());
        assertEquals("remote1", payload.shardFailures().get(0).shard().getClusterAlias());
    }

    public void testADropIsReportedOnTheRemoteClusterThatLostTheDocument() {
        Payload payload = window(new boolean[] { false, false }, false, true).sequencesFromFetch(
            completed(sequence("kept", "1", "2"), sequence("lost", "3", "4", "remote1:logs")),
            List.of(List.of(new SearchHit(1, "kept"), new SearchHit(2, "kept-2")), Arrays.asList(new SearchHit(3, "lost"), null))
        );
        assertEquals(1, payload.values().size());
        assertEquals(1, payload.shardFailures().size());
        assertEquals("remote1", payload.shardFailures().get(0).shard().getClusterAlias());
        assertEquals("remote1:logs", payload.shardFailures().get(0).index());
    }

    public void testDisallowingPartialSequencesReturnsNoneWhenAFetchMisses() {
        SearchHit kept = new SearchHit(1, "kept");
        Payload payload = window(new boolean[] { false, false }, false, false).sequencesFromFetch(
            completed(sequence("kept", "1", "2"), sequence("lost", "3", "4")),
            List.of(List.of(kept, new SearchHit(2, "kept-2")), Arrays.asList(new SearchHit(3, "lost"), null))
        );
        assertEquals(0, payload.values().size());
        assertEquals(1, payload.shardFailures().size());
        assertFalse(kept.hasReferences());
    }

    public void testADropBehindAMissingEventStageIsReportedOnTheClusterThatLostTheDocument() {
        Ordinal first = new Ordinal(Timestamp.of("1"), null, 1L);
        Sequence sequence = new Sequence(new SequenceKey("k"), 3, 0, first, new HitReference("logs", "k"));
        sequence.putMatch(2, new Ordinal(Timestamp.of("3"), null, 3L), new HitReference("remote1:logs", "k-3"));

        Payload payload = window(new boolean[] { false, true, false }, false, true).sequencesFromFetch(
            completed(sequence),
            List.of(Arrays.asList(new SearchHit(1, "k"), null))
        );

        assertEquals(0, payload.values().size());
        assertEquals(1, payload.shardFailures().size());
        assertEquals("remote1", payload.shardFailures().get(0).shard().getClusterAlias());
    }

    public void testADropLeavesTheShardCounts() {
        QueryClient client = new FetchStepQueryClient(remoteCounts(), List.of());
        Payload payload = window(client, new boolean[] { false, false }, false, true).sequencesFromFetch(keptAndLost(), keptAndLostRows());
        assertEquals(remoteCounts(), payload.clusterShards());
        assertEquals(-1, payload.shardFailures().get(0).shard().getShardId().id());
    }

    public void testAFetchFailureNextToADropCountsAsOneFailedShard() {
        QueryClient client = new FetchStepQueryClient(remoteCounts(), List.of(remoteShardFailure()));
        Payload payload = window(client, new boolean[] { false, false }, false, true).sequencesFromFetch(keptAndLost(), keptAndLostRows());
        assertEquals(1, payload.values().size());
        assertEquals(2, payload.shardFailures().size());
        assertEquals(List.of(new EqlClusterShards("remote1", 2, 1, 0, 1)), payload.clusterShards());
    }

    public void testDisallowingPartialSequencesKeepsTheShardCountsOfTheEmptyResult() {
        QueryClient client = new FetchStepQueryClient(remoteCounts(), List.of(remoteShardFailure()));
        Payload payload = window(client, new boolean[] { false, false }, false, false).sequencesFromFetch(keptAndLost(), keptAndLostRows());
        assertEquals(0, payload.values().size());
        assertEquals(List.of(new EqlClusterShards("remote1", 2, 1, 0, 1)), payload.clusterShards());
    }

    public void testDisallowingPartialSequencesReturnsNoneOnAFetchFailureWithoutADrop() {
        SearchHit kept = new SearchHit(1, "kept");
        QueryClient client = new FetchStepQueryClient(remoteCounts(), List.of(remoteShardFailure()));
        Payload payload = window(client, new boolean[] { false, false }, false, false).sequencesFromFetch(
            completed(sequence("kept", "1", "2"), sequence("other", "3", "4")),
            List.of(List.of(kept, new SearchHit(2, "kept-2")), List.of(new SearchHit(3, "other"), new SearchHit(4, "other-2")))
        );
        assertEquals(0, payload.values().size());
        assertEquals(1, payload.shardFailures().size());
        assertEquals(List.of(new EqlClusterShards("remote1", 2, 1, 0, 1)), payload.clusterShards());
        assertFalse(kept.hasReferences());
    }

    public void testSequenceEventsOnAnExternalPointInTimeCarryDocReferences() {
        SearchHit first = hit("e0", 7);
        SearchHit last = hit("e2", 9);
        Payload payload = window(externalPointInTimeClient(), new boolean[] { false, true, false }, false, true).sequencesFromFetch(
            completed(sequence("k", "1", "3")),
            List.of(List.of(first, last))
        );

        List<EqlSearchResponse.Event> events = ((EqlSearchResponse.Sequence) payload.values().get(0)).events();
        assertEquals(new EventDocReference(SHARD, 7), events.get(0).docReference());
        assertNull(events.get(1).docReference());
        assertEquals(new EventDocReference(SHARD, 9), events.get(2).docReference());
        assertFalse(first.hasReferences());
        assertFalse(last.hasReferences());
    }

    public void testAHitWithoutADocReferenceReleasesEveryHit() {
        SearchHit first = hit("kept", 7);
        SearchHit unsorted = new SearchHit(2, "kept-2");
        unsorted.shard(new SearchShardTarget("n1", SHARD, null));
        SearchHit next = hit("other", 9);
        SearchHit last = hit("other-2", 10);
        TumblingWindow window = window(externalPointInTimeClient(), new boolean[] { false, false }, false, true);

        expectThrows(
            IllegalStateException.class,
            () -> window.sequencesFromFetch(
                completed(sequence("kept", "1", "2"), sequence("other", "3", "4")),
                List.of(List.of(first, unsorted), List.of(next, last))
            )
        );

        for (SearchHit hit : List.of(first, unsorted, next, last)) {
            assertFalse(hit.hasReferences());
        }
    }

    private static QueryClient externalPointInTimeClient() {
        return new FetchStepQueryClient() {
            @Override
            public boolean usesExternalPointInTime() {
                return true;
            }
        };
    }

    private static SearchHit hit(String id, int doc) {
        SearchHit hit = new SearchHit(doc, id);
        hit.shard(new SearchShardTarget("n1", SHARD, null));
        long shardDoc = ShardDocSortField.encodeShardAndDoc(randomIntBetween(0, 10), doc);
        hit.sortValues(new SearchSortValues(new Object[] { randomLong(), shardDoc }, new DocValueFormat[] { RAW, RAW }));
        return hit;
    }

    private static List<EqlClusterShards> remoteCounts() {
        return List.of(new EqlClusterShards("remote1", 2, 2, 0, 0));
    }

    private static List<Sequence> keptAndLost() {
        return completed(sequence("kept", "1", "2"), sequence("lost", "3", "4", "remote1:logs"));
    }

    private static List<List<SearchHit>> keptAndLostRows() {
        return List.of(List.of(new SearchHit(1, "kept"), new SearchHit(2, "kept-2")), Arrays.asList(new SearchHit(3, "lost"), null));
    }

    private static ShardSearchFailure remoteShardFailure() {
        SearchShardTarget shard = new SearchShardTarget("n1", new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 0), "remote1");
        return new ShardSearchFailure(new IllegalStateException("lost"), shard);
    }

    private static List<Sequence> completed(Sequence... sequences) {
        SequenceMatcher matcher = new SequenceMatcher(
            sequences[0].hits().size(),
            false,
            TimeValue.MINUS_ONE,
            null,
            new boolean[sequences[0].hits().size()],
            NoopCircuitBreaker.INSTANCE
        );
        for (Sequence sequence : sequences) {
            matcher.addToCompleted(sequence);
        }
        return matcher.completed();
    }

    private static TumblingWindow window(boolean[] missing, boolean descending, boolean allowPartialSequenceResults) {
        return window(new FetchStepQueryClient(), missing, descending, allowPartialSequenceResults);
    }

    private static TumblingWindow window(QueryClient client, boolean[] missing, boolean descending, boolean allowPartialSequenceResults) {
        List<SequenceCriterion> criteria = new ArrayList<>();
        for (int i = 0; i < missing.length; i++) {
            criteria.add(criterion(i, i == 0 && descending));
        }
        return new TumblingWindow(
            client,
            criteria,
            null,
            new SequenceMatcher(missing.length, false, TimeValue.MINUS_ONE, null, missing, NoopCircuitBreaker.INSTANCE),
            List.of(),
            true,
            allowPartialSequenceResults
        );
    }

    private static SequenceCriterion criterion(int stage, boolean descending) {
        return new SequenceCriterion(
            stage,
            new BoxedQueryRequest(
                () -> SearchSourceBuilder.searchSource().size(10).query(matchAllQuery()),
                "@timestamp",
                List.of(),
                Set.of()
            ),
            List.of(),
            null,
            null,
            null,
            descending,
            false
        );
    }

    private static Sequence sequence(String key, String startTimestamp, String endTimestamp) {
        return sequence(key, startTimestamp, endTimestamp, "logs");
    }

    private static Sequence sequence(String key, String startTimestamp, String endTimestamp, String endIndex) {
        Sequence sequence = new Sequence(
            new SequenceKey(key),
            2,
            0,
            new Ordinal(Timestamp.of(startTimestamp), null, 1L),
            new HitReference("logs", key)
        );
        sequence.putMatch(1, new Ordinal(Timestamp.of(endTimestamp), null, 2L), new HitReference(endIndex, key + "-2"));
        return sequence;
    }
}
