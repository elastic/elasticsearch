/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.Scope;
import org.elasticsearch.rest.ServerlessScope;
import org.elasticsearch.rest.action.RestToXContentListener;
import org.elasticsearch.xpack.esql.streaming.CancelStreamRequest;

import java.util.List;

import static org.elasticsearch.rest.RestRequest.Method.POST;

/**
 * Stops the query that writes a stored stream. Unlike DELETE, this leaves the stored pages available to GET until expiry.
 */
@ServerlessScope(Scope.PUBLIC)
public class RestEsqlCancelStreamAction extends BaseRestHandler {
    @Override
    public List<Route> routes() {
        return List.of(new Route(POST, "/_query/stream/{id}/cancel"));
    }

    @Override
    public String getName() {
        return "esql_cancel_stream";
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
        CancelStreamRequest cancel = new CancelStreamRequest(request.param("id"));
        return channel -> client.execute(EsqlStreamCancelAction.INSTANCE, cancel, new RestToXContentListener<>(channel));
    }
}
