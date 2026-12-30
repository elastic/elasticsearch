/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.execution.search;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.xpack.eql.action.EqlClusterShards;

import java.util.List;

// Real clients only report shard counts and fetch failures after opening a point in time and fetching, which fetch-step tests skip.
public class FetchStepQueryClient implements QueryClient {

    private final List<EqlClusterShards> clusterShards;
    private final List<ShardSearchFailure> fetchedShardFailures;

    public FetchStepQueryClient() {
        this(List.of(), List.of());
    }

    public FetchStepQueryClient(List<EqlClusterShards> clusterShards, List<ShardSearchFailure> fetchedShardFailures) {
        this.clusterShards = clusterShards;
        this.fetchedShardFailures = fetchedShardFailures;
    }

    @Override
    public void query(QueryRequest request, ActionListener<SearchResponse> listener) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void fetchHits(Iterable<List<HitReference>> refs, ActionListener<List<List<SearchHit>>> listener) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<EqlClusterShards> clusterShards() {
        return clusterShards;
    }

    @Override
    public List<ShardSearchFailure> fetchedShardFailures() {
        return fetchedShardFailures;
    }
}
