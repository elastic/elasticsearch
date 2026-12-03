/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex.action;

import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.Scope;
import org.elasticsearch.rest.ServerlessScope;
import org.elasticsearch.rest.action.RestToXContentListener;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexProperties;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.rest.RestRequest.Method.PUT;

@ServerlessScope(Scope.INTERNAL)
public class RestPutAiIndexAction extends BaseRestHandler {

    @Override
    public String getName() {
        return "context_engine_put_ai_index_action";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(PUT, "/_context_engine/ai_index/{id}"));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest restRequest, NodeClient client) throws IOException {
        final AiIndexProperties properties;
        try (XContentParser parser = restRequest.contentParser()) {
            properties = AiIndexProperties.fromXContent(parser);
        }
        PutAiIndexAction.Request request = new PutAiIndexAction.Request(
            restRequest.param("id"),
            restRequest.param("space"),
            restRequest.paramAsBoolean("create", false),
            properties
        );
        return channel -> client.execute(
            PutAiIndexAction.INSTANCE,
            request,
            new RestToXContentListener<>(channel, PutAiIndexAction.Response::status, r -> null)
        );
    }
}
