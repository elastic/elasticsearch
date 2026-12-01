/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.protocol.xpack.XPackUsageRequest;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.bucket.SingleBucketAggregation;
import org.elasticsearch.search.aggregations.metrics.Cardinality;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.action.XPackUsageFeatureAction;
import org.elasticsearch.xpack.core.action.XPackUsageFeatureResponse;
import org.elasticsearch.xpack.core.action.XPackUsageFeatureTransportAction;
import org.elasticsearch.xpack.core.contextengine.ContextEngineFeatureSetUsage;

import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.DELETED_AT_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ID;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

/**
 * Reports how many session memories and session events are stored. A memory counts once however often it was revised, and not at all
 * once it is forgotten.
 */
public class ContextEngineUsageTransportAction extends XPackUsageFeatureTransportAction {

    private static final String MEMORIES_AGG = "memories";
    private static final String FORGOTTEN_AGG = "forgotten";

    private final Client client;

    @Inject
    public ContextEngineUsageTransportAction(
        TransportService transportService,
        ClusterService clusterService,
        ThreadPool threadPool,
        ActionFilters actionFilters,
        Client client
    ) {
        super(XPackUsageFeatureAction.CONTEXT_ENGINE.name(), transportService, clusterService, threadPool, actionFilters);
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
    }

    @Override
    protected void localClusterStateOperation(
        Task task,
        XPackUsageRequest request,
        ClusterState state,
        ActionListener<XPackUsageFeatureResponse> listener
    ) {
        SearchRequest memoriesRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        )
            .source(
                new SearchSourceBuilder().size(0)
                    .aggregation(AggregationBuilders.cardinality(MEMORIES_AGG).field(ID.getPreferredName()))
                    .aggregation(
                        AggregationBuilders.filter(FORGOTTEN_AGG, QueryBuilders.existsQuery(DELETED_AT_FIELD))
                            .subAggregation(AggregationBuilders.cardinality(MEMORIES_AGG).field(ID.getPreferredName()))
                    )
            );
        SearchRequest eventsRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        ).source(new SearchSourceBuilder().size(0).trackTotalHits(true));
        client.search(memoriesRequest, listener.delegateFailureAndWrap((l, memoriesResponse) -> {
            long sessionMemories = 0;
            if (memoriesResponse.getAggregations() != null) {
                Cardinality memories = memoriesResponse.getAggregations().get(MEMORIES_AGG);
                SingleBucketAggregation forgotten = memoriesResponse.getAggregations().get(FORGOTTEN_AGG);
                Cardinality forgottenMemories = forgotten.getAggregations().get(MEMORIES_AGG);
                sessionMemories = Math.max(0, memories.getValue() - forgottenMemories.getValue());
            }
            long memoryCount = sessionMemories;
            client.search(
                eventsRequest,
                l.map(
                    eventsResponse -> new XPackUsageFeatureResponse(
                        new ContextEngineFeatureSetUsage(true, true, memoryCount, eventsResponse.getHits().getTotalHits().value())
                    )
                )
            );
        }));
    }
}
