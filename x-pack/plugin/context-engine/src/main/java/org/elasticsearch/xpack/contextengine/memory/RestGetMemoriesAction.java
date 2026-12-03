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
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.rest.RestRequest.Method.POST;

@ServerlessScope(Scope.INTERNAL)
public class RestGetMemoriesAction extends BaseRestHandler {

    @Override
    public String getName() {
        return "context_engine_memory_mget_action";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(POST, "/_context_engine/memory/_mget"));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest restRequest, NodeClient client) throws IOException {
        GetMemoriesAction.Request request;
        try (XContentParser parser = restRequest.contentParser()) {
            request = GetMemoriesAction.Request.parse(parser);
        }
        return channel -> client.execute(GetMemoriesAction.INSTANCE, request, new RestToXContentListener<>(channel));
    }
}
