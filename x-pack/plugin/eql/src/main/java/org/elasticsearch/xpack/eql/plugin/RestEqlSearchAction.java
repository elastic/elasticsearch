/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.eql.plugin;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.rest.Scope;
import org.elasticsearch.rest.ServerlessScope;
import org.elasticsearch.rest.action.RestActions;
import org.elasticsearch.rest.action.RestCancellableNodeClient;
import org.elasticsearch.rest.action.search.SearchParamsParser;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.eql.action.EqlSearchAction;
import org.elasticsearch.xpack.eql.action.EqlSearchRequest;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse;
import org.elasticsearch.xpack.ql.InvalidArgumentException;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.elasticsearch.rest.RestRequest.Method.GET;
import static org.elasticsearch.rest.RestRequest.Method.POST;
import static org.elasticsearch.xpack.ql.util.LoggingUtils.logOnFailure;

@ServerlessScope(Scope.PUBLIC)
public class RestEqlSearchAction extends BaseRestHandler {
    private static final Logger LOGGER = LogManager.getLogger(RestEqlSearchAction.class);
    private static final String SEARCH_PATH = "/{index}/_eql/search";
    private final CrossProjectModeDecider crossProjectModeDecider;

    public RestEqlSearchAction(CrossProjectModeDecider crossProjectModeDecider) {
        this.crossProjectModeDecider = crossProjectModeDecider;
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(GET, SEARCH_PATH), new Route(POST, SEARCH_PATH));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        boolean crossProjectEnabled = crossProjectModeDecider.crossProjectEnabled();
        EqlSearchRequest eqlRequest;
        String indices;
        try (XContentParser parser = request.contentOrSourceParamParser()) {
            eqlRequest = EqlSearchRequest.fromXContent(parser);
            indices = request.param("index");
            eqlRequest.indices(Strings.splitStringByCommaToArray(indices));
            IndicesOptions indicesOptions = IndicesOptions.fromRequest(request, eqlRequest.indicesOptions());
            if (crossProjectEnabled) {
                indicesOptions = IndicesOptions.builder(indicesOptions)
                    .crossProjectModeOptions(new IndicesOptions.CrossProjectModeOptions(true))
                    .build();
            }
            eqlRequest.indicesOptions(indicesOptions);
            if (request.hasParam("wait_for_completion_timeout")) {
                eqlRequest.waitForCompletionTimeout(
                    request.paramAsTime("wait_for_completion_timeout", eqlRequest.waitForCompletionTimeout())
                );
            }
            if (request.hasParam("keep_alive")) {
                eqlRequest.keepAlive(request.paramAsTime("keep_alive", eqlRequest.keepAlive()));
            }
            eqlRequest.keepOnCompletion(request.paramAsBoolean("keep_on_completion", eqlRequest.keepOnCompletion()));
            eqlRequest.ccsMinimizeRoundtrips(SearchParamsParser.parseCcsMinimizeRoundtrips(Optional.of(crossProjectEnabled), request));
            eqlRequest.allowPartialSearchResults(
                request.paramAsBoolean("allow_partial_search_results", eqlRequest.allowPartialSearchResults())
            );
            eqlRequest.allowPartialSequenceResults(
                request.paramAsBoolean("allow_partial_sequence_results", eqlRequest.allowPartialSequenceResults())
            );
            eqlRequest.projectRouting(request.param("project_routing", eqlRequest.getProjectRouting()));
            if (crossProjectEnabled == false && eqlRequest.getProjectRouting() != null) {
                throw new InvalidArgumentException("[project_routing] is only allowed when cross-project search is enabled");
            }
        }

        return channel -> {
            RestCancellableNodeClient cancellableClient = new RestCancellableNodeClient(client, request.getHttpChannel());
            ThreadContext threadContext = client.threadPool().getThreadContext();
            cancellableClient.execute(
                EqlSearchAction.INSTANCE,
                eqlRequest,
                RestActions.wrapWithSearchMetricsHeader(threadContext, EqlSearchResponse::directoryMetrics, new ActionListener<>() {
                    @Override
                    public void onResponse(EqlSearchResponse response) {
                        try {
                            XContentBuilder builder = channel.newBuilder(request.getXContentType(), XContentType.JSON, true);
                            response.toXContent(builder, request);
                            channel.sendResponse(new RestResponse(RestStatus.OK, builder));
                        } catch (Exception e) {
                            onFailure(e);
                        }
                    }

                    @Override
                    public void onFailure(Exception e) {
                        Exception finalException = e;
                        /*
                         * In a scenario when Security is enabled and a wildcarded pattern gets resolved to no index, the original error
                         * message will not contain the initial pattern, but "*,-*". So, we'll throw a INFE from the PreAnalyzer that will
                         * contain as cause the VerificationException with "*,-*" pattern but we'll rewrite the INFE here with the initial
                         * pattern that failed resolving. More details here https://github.com/elastic/elasticsearch/issues/63529
                         */
                        if (e instanceof IndexNotFoundException infe) {
                            if (infe.getIndex() != null && infe.getIndex().getName().equals("Unknown index [*,-*]")) {
                                finalException = new IndexNotFoundException(indices, infe.getCause());
                            }
                        }
                        logOnFailure(LOGGER, finalException);
                        try {
                            channel.sendResponse(new RestResponse(channel, finalException));
                        } catch (Exception inner) {
                            inner.addSuppressed(finalException);
                            LOGGER.error("failed to send failure response", inner);
                        }
                    }
                })
            );
        };
    }

    @Override
    public String getName() {
        return "eql_search";
    }

    @Override
    public boolean tracksCallers() {
        return true;
    }

    @Override
    public Set<String> supportedCapabilities() {
        return EqlCapabilities.CAPABILITIES;
    }
}
