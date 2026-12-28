/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.datasource;

import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestRequestFilter;
import org.elasticsearch.rest.Scope;
import org.elasticsearch.rest.ServerlessScope;
import org.elasticsearch.rest.action.RestToXContentListener;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.esql.datasources.EsqlDataSourcesCapabilities;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.rest.RestRequest.Method.POST;

/**
 * REST handler for {@code POST /_query/data_source/_test}.
 * Accepts the full data source configuration in the request body and opens a live connection to verify
 * the settings are reachable. The data source does not need to exist in cluster state — this endpoint
 * is intended for validating a new configuration before saving it.
 * Response: {@code {}} on success; a failed probe, an unregistered type or invalid settings return a 400 error.
 *
 * <p>Registration is gated by {@link #ESQL_DATA_SOURCE_TEST_CONNECTION_FEATURE_FLAG} (snapshot-on,
 * release-off). When the flag is off the handler is not registered. With federation still on,
 * {@code POST /_query/data_source/_test} then hits CRUD's {@code /_query/data_source/{name}}
 * template and returns {@code 405 Incorrect HTTP method} rather than a probe response.
 *
 * <p>Implements {@link RestRequestFilter} with the same secret-field mask as {@link RestPutDataSourceAction}
 * so that credential values ({@code secret_key}, {@code sas_token}, etc.) are not written to the audit
 * log in plain text when {@code emit_request_body} is enabled.
 */
@ServerlessScope(Scope.PUBLIC)
public class RestTestDataSourceConnectionAction extends BaseRestHandler implements RestRequestFilter {

    /**
     * Gates {@code POST /_query/data_source/_test}. Snapshot-on, release-off; override in release with
     * {@code -Des.esql_data_source_test_connection_feature_flag_enabled=true}.
     */
    public static final FeatureFlag ESQL_DATA_SOURCE_TEST_CONNECTION_FEATURE_FLAG = new FeatureFlag("esql_data_source_test_connection");

    // Mirrors HttpDataSourcePlugin.ESQL_EXTERNAL_DATASOURCES_LOCAL_FEATURE_FLAG without importing
    // the http-datasource plugin (wrong dependency direction). Both check the same JVM property.
    private static final FeatureFlag LOCAL_TYPE_FLAG = new FeatureFlag("esql_external_datasources_local");

    private final Set<String> filteredFields;

    public RestTestDataSourceConnectionAction(Set<String> secretSettingNames) {
        this.filteredFields = secretSettingNames.stream().map(name -> "settings." + name).collect(Collectors.toUnmodifiableSet());
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(POST, "/_query/data_source/_test"));
    }

    @Override
    public String getName() {
        return "esql_test_data_source_connection";
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        final TestDataSourceConnectionAction.Request req;
        try (XContentParser parser = request.contentParser()) {
            req = TestDataSourceConnectionAction.Request.fromXContent(parser);
        }
        return channel -> client.execute(TestDataSourceConnectionAction.INSTANCE, req, new RestToXContentListener<>(channel));
    }

    @Override
    public Set<String> getFilteredFields() {
        return filteredFields;
    }

    @Override
    public Set<String> supportedCapabilities() {
        Set<String> caps = new HashSet<>(
            Set.of(
                EsqlDataSourcesCapabilities.DATA_SOURCES,
                EsqlDataSourcesCapabilities.DATA_SOURCES_SERVERLESS_SCOPE,
                EsqlDataSourcesCapabilities.EXTERNAL_DATASET_MESSAGES
            )
        );
        if (ESQL_DATA_SOURCE_TEST_CONNECTION_FEATURE_FLAG.isEnabled()) {
            caps.add(EsqlDataSourcesCapabilities.DATA_SOURCE_TEST_CONNECTION);
            caps.add(EsqlDataSourcesCapabilities.DATA_SOURCE_TEST_CONNECTION_SUCCESS_OR_ERROR);
        }
        if (LOCAL_TYPE_FLAG.isEnabled()) {
            caps.add(EsqlDataSourcesCapabilities.DATA_SOURCE_LOCAL_TYPE);
        }
        return Set.copyOf(caps);
    }
}
