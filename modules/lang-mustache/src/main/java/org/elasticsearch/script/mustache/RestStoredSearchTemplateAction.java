/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.script.mustache;

import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.rest.Scope;
import org.elasticsearch.rest.ServerlessScope;
import org.elasticsearch.rest.action.RestRefCountedChunkedToXContentListener;
import org.elasticsearch.rest.action.search.RestSearchAction;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.rest.RestRequest.Method.GET;
import static org.elasticsearch.rest.RestRequest.Method.POST;

/**
 * Runs a stored search template by id. Only template params are accepted, so the query shape is fixed by the stored template.
 */
@ServerlessScope(Scope.PUBLIC)
public class RestStoredSearchTemplateAction extends BaseRestHandler {

    private static final Set<String> RESPONSE_PARAMS = Set.of(
        RestSearchTemplateAction.TYPED_KEYS_PARAM,
        RestSearchAction.TOTAL_HITS_AS_INT_PARAM
    );

    private static final ObjectParser<SearchTemplateRequest, Void> PARSER = new ObjectParser<>("stored_search_template");
    static {
        PARSER.declareField(
            (parser, request, context) -> request.setScriptParams(parser.map()),
            new ParseField("params"),
            ObjectParser.ValueType.OBJECT
        );
    }

    @Override
    public List<Route> routes() {
        return List.of(
            new Route(GET, "/_search/template/{id}"),
            new Route(POST, "/_search/template/{id}"),
            new Route(GET, "/{index}/_search/template/{id}"),
            new Route(POST, "/{index}/_search/template/{id}")
        );
    }

    @Override
    public String getName() {
        return "stored_search_template_action";
    }

    @Override
    public RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        SearchTemplateRequest searchTemplateRequest = new SearchTemplateRequest(
            new SearchRequest(Strings.splitStringByCommaToArray(request.param("index")))
        );
        searchTemplateRequest.setScriptType(ScriptType.STORED);
        searchTemplateRequest.setScript(request.param("id"));
        searchTemplateRequest.setScriptParams(Map.of());
        if (request.hasContentOrSourceParam()) {
            try (XContentParser parser = request.contentOrSourceParamParser()) {
                PARSER.parse(parser, searchTemplateRequest, null);
            }
        }
        return channel -> client.execute(
            MustachePlugin.SEARCH_TEMPLATE_ACTION,
            searchTemplateRequest,
            new RestRefCountedChunkedToXContentListener<>(channel) {
                @Override
                protected RestStatus getRestStatus(SearchTemplateResponse searchTemplateResponse) {
                    return searchTemplateResponse.status();
                }
            }
        );
    }

    @Override
    protected Set<String> responseParams() {
        return RESPONSE_PARAMS;
    }
}
