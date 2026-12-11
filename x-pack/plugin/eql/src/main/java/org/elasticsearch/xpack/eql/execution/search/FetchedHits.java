/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License 2.0.
 */

package org.elasticsearch.xpack.eql.execution.search;

import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterAware.QualifiedIndexExpression;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse.Event;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

public final class FetchedHits {

    private FetchedHits() {}

    public static <T> List<ShardSearchFailure> dropIncomplete(
        List<T> matches,
        Function<T, List<HitReference>> references,
        List<List<SearchHit>> hits,
        List<T> keptMatches,
        List<List<SearchHit>> keptHits
    ) {
        Map<String, String> lostIndexByCluster = new LinkedHashMap<>();
        Map<String, Integer> droppedByCluster = new HashMap<>();
        for (int i = 0; i < matches.size(); i++) {
            List<SearchHit> row = hits.get(i);
            if (missingHit(row) == false) {
                keptMatches.add(matches.get(i));
                keptHits.add(row);
                continue;
            }
            release(row);
            List<HitReference> rowReferences = references.apply(matches.get(i));
            assert rowReferences.size() == row.size() : "fetched row and references are misaligned";
            Set<String> lostOn = new HashSet<>();
            for (int slot = 0; slot < row.size(); slot++) {
                if (row.get(slot) == null) {
                    QualifiedIndexExpression lost = RemoteClusterAware.splitIndexName(rowReferences.get(slot).index());
                    lostIndexByCluster.putIfAbsent(lost.clusterAlias(), lost.indexExpression());
                    lostOn.add(lost.clusterAlias());
                }
            }
            for (String cluster : lostOn) {
                droppedByCluster.merge(cluster, 1, Integer::sum);
            }
        }
        List<ShardSearchFailure> drops = new ArrayList<>(lostIndexByCluster.size());
        lostIndexByCluster.forEach(
            (cluster, index) -> drops.add(
                new ShardSearchFailure(
                    new IllegalStateException(
                        "Dropped [" + droppedByCluster.get(cluster) + "] matches because a document could not be fetched"
                    ),
                    new SearchShardTarget(null, new ShardId(index, IndexMetadata.INDEX_UUID_NA_VALUE, -1), cluster)
                )
            )
        );
        return drops;
    }

    public static List<ShardSearchFailure> reportDrops(Collection<ShardSearchFailure> existing, List<ShardSearchFailure> drops) {
        List<ShardSearchFailure> failures = new ArrayList<>(existing);
        failures.addAll(drops);
        return List.copyOf(failures);
    }

    public static List<HitReference> fetchedReferences(List<HitReference> references) {
        List<HitReference> fetched = new ArrayList<>(references.size());
        for (HitReference reference : references) {
            if (reference != null) {
                fetched.add(reference);
            }
        }
        return fetched;
    }

    public static List<Event> referencedEvents(List<HitReference> references) {
        List<Event> events = new ArrayList<>(references.size());
        for (HitReference reference : references) {
            if (reference == null) {
                events.add(Event.MISSING_EVENT);
            } else {
                assert reference.docReference() != null : "no document reference for " + reference;
                events.add(new Event(reference.index(), reference.id(), null, null, false, reference.docReference()));
            }
        }
        return events;
    }

    public static void releaseRows(List<List<SearchHit>> rows) {
        for (List<SearchHit> row : rows) {
            release(row);
        }
    }

    private static boolean missingHit(List<SearchHit> row) {
        for (SearchHit hit : row) {
            if (hit == null) {
                return true;
            }
        }
        return false;
    }

    private static void release(List<SearchHit> row) {
        for (SearchHit hit : row) {
            if (hit != null) {
                hit.decRef();
            }
        }
    }
}
