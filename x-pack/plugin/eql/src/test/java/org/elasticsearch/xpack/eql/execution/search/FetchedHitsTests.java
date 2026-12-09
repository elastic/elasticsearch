/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License 2.0.
 */

package org.elasticsearch.xpack.eql.execution.search;

import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

public class FetchedHitsTests extends ESTestCase {

    private final List<SearchHit> pooledHitsToRelease = new ArrayList<>();

    @After
    public void releasePooledSearchHits() {
        for (SearchHit hit : pooledHitsToRelease) {
            hit.decRef();
        }
        pooledHitsToRelease.clear();
    }

    public void testDropsAMatchWhoseFetchMissedAHitAndKeepsTheOthers() {
        SearchHit kept = hit("kept");
        SearchHit dropped = new SearchHit(1, "dropped");
        dropped.mustIncRef();
        List<String> matches = List.of("complete", "incomplete");
        List<List<SearchHit>> rows = List.of(List.of(kept), Arrays.asList(dropped, null));
        List<String> keptMatches = new ArrayList<>();
        List<List<SearchHit>> keptRows = new ArrayList<>();

        List<ShardSearchFailure> drops = FetchedHits.dropIncomplete(
            matches,
            references(Map.of("complete", List.of("logs"), "incomplete", List.of("logs", "logs"))),
            rows,
            keptMatches,
            keptRows
        );
        dropped.decRef();

        assertThat(keptMatches, contains("complete"));
        assertThat(keptRows, contains(List.of(kept)));
        assertFalse(dropped.hasReferences());
        assertThat(drops, hasSize(1));
        assertThat(drops.get(0).getCause().getMessage(), equalTo("Dropped [1] matches because a document could not be fetched"));
        assertThat(drops.get(0).shard().getClusterAlias(), nullValue());
        assertThat(drops.get(0).index(), equalTo("logs"));
    }

    public void testDroppingOneRowKeepsTheReferenceHeldByAnotherRow() {
        SearchHit shared = new SearchHit(1, "shared");
        shared.mustIncRef();
        shared.mustIncRef();
        List<String> matches = List.of("kept", "dropped");
        List<List<SearchHit>> rows = List.of(List.of(shared), Arrays.asList(shared, null));
        List<String> keptMatches = new ArrayList<>();
        List<List<SearchHit>> keptRows = new ArrayList<>();

        FetchedHits.dropIncomplete(
            matches,
            references(Map.of("kept", List.of("logs"), "dropped", List.of("logs", "logs"))),
            rows,
            keptMatches,
            keptRows
        );

        assertThat(keptMatches, contains("kept"));
        assertTrue(shared.hasReferences());
        shared.decRef();
        assertTrue(shared.hasReferences());
        shared.decRef();
        assertFalse(shared.hasReferences());
    }

    public void testKeepsEveryMatchWhenEveryHitWasFetched() {
        SearchHit first = hit("1");
        SearchHit second = hit("2");
        List<String> matches = List.of("only");
        List<List<SearchHit>> rows = List.of(List.of(first, second));
        List<String> keptMatches = new ArrayList<>();
        List<List<SearchHit>> keptRows = new ArrayList<>();

        List<ShardSearchFailure> drops = FetchedHits.dropIncomplete(
            matches,
            references(Map.of("only", List.of("logs", "remote1:logs"))),
            rows,
            keptMatches,
            keptRows
        );

        assertThat(keptMatches, contains("only"));
        assertThat(keptRows, contains(List.of(first, second)));
        assertThat(drops, empty());
    }

    public void testDropsEveryMatchWhenEachOneMissedAHit() {
        SearchHit dropped = new SearchHit(2, "dropped");
        dropped.mustIncRef();
        List<String> matches = List.of("incomplete");
        List<List<SearchHit>> rows = List.of(Arrays.asList(null, dropped));
        List<String> keptMatches = new ArrayList<>();
        List<List<SearchHit>> keptRows = new ArrayList<>();

        FetchedHits.dropIncomplete(matches, references(Map.of("incomplete", List.of("logs", "logs"))), rows, keptMatches, keptRows);
        dropped.decRef();

        assertThat(keptMatches, empty());
        assertThat(keptRows, empty());
        assertFalse(dropped.hasReferences());
    }

    public void testADropIsReportedOnTheClusterThatLostTheDocument() {
        List<String> matches = List.of("lost-on-remote1", "also-lost-on-remote1", "lost-on-both");
        List<List<SearchHit>> rows = List.of(
            Arrays.asList(new SearchHit(1, "a"), null),
            Arrays.asList(null, new SearchHit(2, "b")),
            Arrays.asList(null, null)
        );

        List<ShardSearchFailure> drops = FetchedHits.dropIncomplete(
            matches,
            references(
                Map.of(
                    "lost-on-remote1",
                    List.of("logs", "remote1:logs"),
                    "also-lost-on-remote1",
                    List.of("remote1:logs-2", "logs"),
                    "lost-on-both",
                    List.of("logs", "remote1:logs")
                )
            ),
            rows,
            new ArrayList<>(),
            new ArrayList<>()
        );

        assertThat(
            drops.stream()
                .map(failure -> failure.shard().getClusterAlias() + " " + failure.index() + " " + failure.getCause().getMessage())
                .toList(),
            containsInAnyOrder(
                "remote1 remote1:logs Dropped [3] matches because a document could not be fetched",
                "null logs Dropped [1] matches because a document could not be fetched"
            )
        );
    }

    public void testFetchedReferencesSkipAMissingEventStage() {
        HitReference first = new HitReference("logs", "1");
        HitReference third = new HitReference("remote1:logs", "3");

        assertThat(FetchedHits.fetchedReferences(Arrays.asList(first, null, third)), contains(first, third));
    }

    private static Function<String, List<HitReference>> references(Map<String, List<String>> indicesByMatch) {
        return match -> indicesByMatch.get(match).stream().map(index -> new HitReference(index, match)).toList();
    }

    private SearchHit hit(String id) {
        SearchHit hit = new SearchHit(pooledHitsToRelease.size(), id);
        pooledHitsToRelease.add(hit);
        return hit;
    }
}
