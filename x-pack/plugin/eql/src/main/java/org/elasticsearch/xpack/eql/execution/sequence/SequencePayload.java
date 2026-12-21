/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.execution.sequence;

import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.xpack.eql.action.EqlClusterShards;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse.Event;
import org.elasticsearch.xpack.eql.execution.payload.AbstractPayload;
import org.elasticsearch.xpack.eql.execution.search.FetchedHits;

import java.util.ArrayList;
import java.util.List;

class SequencePayload extends AbstractPayload {

    private final List<EqlSearchResponse.Sequence> values;

    SequencePayload(
        List<Sequence> sequences,
        List<List<SearchHit>> docs,
        boolean timedOut,
        TimeValue timeTook,
        List<ShardSearchFailure> shardFailures,
        List<EqlClusterShards> clusterShards
    ) {
        super(timedOut, timeTook, shardFailures, clusterShards);
        values = new ArrayList<>(sequences.size());

        for (int i = 0; i < sequences.size(); i++) {
            Sequence s = sequences.get(i);
            List<SearchHit> hits = docs.get(i);
            List<Event> events = new ArrayList<>(hits.size());
            for (SearchHit hit : hits) {
                if (hit == null) {
                    events.add(Event.MISSING_EVENT);
                } else {
                    try {
                        // Event(SearchHit) owns _source and fetch fields; then release the hit.
                        events.add(new Event(hit));
                    } finally {
                        hit.decRef();
                    }
                }

            }
            values.add(new EqlSearchResponse.Sequence(s.key().asList(), events));
        }
    }

    SequencePayload(
        List<Sequence> sequences,
        boolean timedOut,
        TimeValue timeTook,
        List<ShardSearchFailure> shardFailures,
        List<EqlClusterShards> clusterShards
    ) {
        super(timedOut, timeTook, shardFailures, clusterShards);
        values = new ArrayList<>(sequences.size());
        for (Sequence s : sequences) {
            values.add(new EqlSearchResponse.Sequence(s.key().asList(), FetchedHits.referencedEvents(s.hits())));
        }
    }

    @Override
    public Type resultType() {
        return Type.SEQUENCE;
    }

    @Override
    public List<EqlSearchResponse.Sequence> values() {
        return values;
    }
}
