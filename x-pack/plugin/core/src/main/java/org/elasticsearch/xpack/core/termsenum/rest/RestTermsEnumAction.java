/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.termsenum.rest;

import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.Scope;
import org.elasticsearch.rest.ServerlessScope;
import org.elasticsearch.rest.action.RestToXContentListener;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumAction;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumRequest;

import java.io.IOException;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.rest.RestRequest.Method.GET;
import static org.elasticsearch.rest.RestRequest.Method.POST;

@ServerlessScope(Scope.PUBLIC)
public class RestTermsEnumAction extends BaseRestHandler {

    private static final Set<String> CAPABILITIES = Set.of("allow_partial");

    private final CrossProjectModeDecider crossProjectModeDecider;

    public RestTermsEnumAction(CrossProjectModeDecider crossProjectModeDecider) {
        this.crossProjectModeDecider = crossProjectModeDecider;
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(GET, "/{index}/_terms_enum"), new Route(POST, "/{index}/_terms_enum"));
    }

    @Override
    public String getName() {
        return "term_enum_action";
    }

    @Override
    public Set<String> supportedCapabilities() {
        return CAPABILITIES;
    }

    @Override
    public RestChannelConsumer prepareRequest(final RestRequest request, final NodeClient client) throws IOException {
        final String[] indices = Strings.splitStringByCommaToArray(request.param("index"));
        try (XContentParser parser = request.contentOrSourceParamParser()) {
            TermsEnumRequest termEnumRequest = TermsEnumAction.fromXContent(parser, indices);
            final boolean crossProjectEnabled = crossProjectModeDecider.crossProjectEnabled();
            if (crossProjectEnabled && termEnumRequest.allowsCrossProject()) {
                termEnumRequest.indicesOptions(
                    IndicesOptions.builder(termEnumRequest.indicesOptions())
                        .crossProjectModeOptions(new IndicesOptions.CrossProjectModeOptions(true))
                        .build()
                );
                termEnumRequest.includeResolvedTo(true);
            }
            return channel -> client.execute(TermsEnumAction.INSTANCE, termEnumRequest, new RestToXContentListener<>(channel));
        }
    }

}
