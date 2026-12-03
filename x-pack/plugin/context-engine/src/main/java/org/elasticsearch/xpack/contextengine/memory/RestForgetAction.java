/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.action.support.WriteRequest.RefreshPolicy;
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
public class RestForgetAction extends BaseRestHandler {

    @Override
    public String getName() {
        return "context_engine_forget_action";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(POST, "/_context_engine/memory/_forget"));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest restRequest, NodeClient client) throws IOException {
        ForgetAction.Request request;
        try (XContentParser parser = restRequest.contentParser()) {
            request = ForgetAction.Request.parse(parser);
        }
        if (restRequest.hasParam("refresh")) {
            request.refreshPolicy(RefreshPolicy.parse(restRequest.param("refresh")));
        }
        return channel -> client.execute(ForgetAction.INSTANCE, request, new RestToXContentListener<>(channel));
    }
}
