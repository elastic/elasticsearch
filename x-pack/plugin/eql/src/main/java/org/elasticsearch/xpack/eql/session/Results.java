/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.session;

import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.TotalHits.Relation;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.xpack.eql.action.EqlClusterShards;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse.Event;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse.Sequence;
import org.elasticsearch.xpack.eql.session.Payload.Type;

import java.util.List;
import java.util.Map;

public class Results {

    private final TotalHits totalHits;
    private final List<?> results;
    private final boolean timedOut;
    private final TimeValue tookTime;
    private final Type type;
    private final List<ShardSearchFailure> shardFailures;
    private final List<EqlClusterShards> clusterShards;
    private final DirectoryMetrics directoryMetrics;
    private final Map<String, List<ShardSearchFailure>> skippedClusters;
    private Releasable fetchCharge;

    public static Results fromPayload(Payload payload) {
        return fromPayload(payload, DirectoryMetrics.EMPTY, Map.of());
    }

    public static Results fromPayload(
        Payload payload,
        DirectoryMetrics directoryMetrics,
        Map<String, List<ShardSearchFailure>> skippedClusters
    ) {
        List<?> values = payload.values();
        return new Results(
            new TotalHits(values.size(), Relation.EQUAL_TO),
            payload.timeTook(),
            payload.timedOut(),
            values,
            payload.resultType(),
            payload.shardFailures(),
            payload.clusterShards(),
            directoryMetrics,
            skippedClusters,
            payload.takeFetchCharge()
        );
    }

    Results(
        TotalHits totalHits,
        TimeValue tookTime,
        boolean timedOut,
        List<?> results,
        Type type,
        List<ShardSearchFailure> shardFailures,
        List<EqlClusterShards> clusterShards,
        DirectoryMetrics directoryMetrics,
        Map<String, List<ShardSearchFailure>> skippedClusters,
        @Nullable Releasable fetchCharge
    ) {
        this.totalHits = totalHits;
        this.tookTime = tookTime;
        this.timedOut = timedOut;
        this.results = results;
        this.type = type;
        this.shardFailures = shardFailures;
        this.clusterShards = List.copyOf(clusterShards);
        this.directoryMetrics = directoryMetrics;
        this.skippedClusters = skippedClusters;
        this.fetchCharge = fetchCharge;
    }

    public TotalHits totalHits() {
        return totalHits;
    }

    @SuppressWarnings("unchecked")
    public List<Event> events() {
        return type == Type.EVENT ? (List<Event>) results : null;
    }

    @SuppressWarnings("unchecked")
    public List<Sequence> sequences() {
        return (type == Type.SEQUENCE || type == Type.SAMPLE) ? (List<Sequence>) results : null;
    }

    public List<ShardSearchFailure> shardFailures() {
        return shardFailures;
    }

    public List<EqlClusterShards> clusterShards() {
        return clusterShards;
    }

    public DirectoryMetrics directoryMetrics() {
        return directoryMetrics;
    }

    public Map<String, List<ShardSearchFailure>> skippedClusters() {
        return skippedClusters;
    }

    public TimeValue tookTime() {
        return tookTime;
    }

    public boolean timedOut() {
        return timedOut;
    }

    @Nullable
    public Releasable takeFetchCharge() {
        Releasable charge = fetchCharge;
        fetchCharge = null;
        return charge;
    }
}
