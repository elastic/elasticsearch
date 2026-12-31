/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.execution.payload;

import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.eql.action.EqlClusterShards;
import org.elasticsearch.xpack.eql.session.Payload;

import java.util.List;

public abstract class AbstractPayload implements Payload {

    private final boolean timedOut;
    private final TimeValue timeTook;
    private final List<ShardSearchFailure> shardFailures;
    private final List<EqlClusterShards> clusterShards;
    private Releasable fetchCharge;

    protected AbstractPayload(
        boolean timedOut,
        TimeValue timeTook,
        List<ShardSearchFailure> shardFailures,
        List<EqlClusterShards> clusterShards
    ) {
        this.timedOut = timedOut;
        this.timeTook = timeTook;
        this.shardFailures = shardFailures;
        this.clusterShards = List.copyOf(clusterShards);
    }

    @Override
    public boolean timedOut() {
        return timedOut;
    }

    @Override
    public TimeValue timeTook() {
        return timeTook;
    }

    @Override
    public List<ShardSearchFailure> shardFailures() {
        return shardFailures;
    }

    @Override
    public List<EqlClusterShards> clusterShards() {
        return clusterShards;
    }

    public void adoptFetchCharge(@Nullable Releasable charge) {
        assert fetchCharge == null : "a fetch charge was already adopted";
        fetchCharge = charge;
    }

    @Override
    @Nullable
    public Releasable takeFetchCharge() {
        Releasable charge = fetchCharge;
        fetchCharge = null;
        return charge;
    }
}
