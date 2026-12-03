/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.Scope;
import org.elasticsearch.rest.ServerlessScope;
import org.elasticsearch.rest.action.RestToXContentListener;

import java.util.List;

import static org.elasticsearch.rest.RestRequest.Method.GET;

@ServerlessScope(Scope.INTERNAL)
public class RestReadRevisedMemoriesAction extends BaseRestHandler {

    @Override
    public String getName() {
        return "context_engine_memory_revised_action";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(GET, "/_context_engine/memory/_revised"));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest restRequest, NodeClient client) {
        ReadRevisedMemoriesAction.Request request = new ReadRevisedMemoriesAction.Request(
            restRequest.param("space"),
            restRequest.param("ai_index_id"),
            restRequest.param("since"),
            restRequest.param("after"),
            restRequest.paramAsInt("size", ReadRevisedMemoriesAction.DEFAULT_SIZE)
        );
        return channel -> client.execute(ReadRevisedMemoriesAction.INSTANCE, request, new RestToXContentListener<>(channel));
    }
}
