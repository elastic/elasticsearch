/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.FeatureFlag;
import org.elasticsearch.test.cluster.util.resource.Resource;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.junit.ClassRule;

import java.io.IOException;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code POST /_metering/usage} with security: Kibana writes, as {@code kibana_system} or as its service account; others with
 * cluster privileges short of {@code manage} don't.
 */
public class StoreUsageRestIT extends ESRestTestCase {

    private static final String PASSWORD = "secret-test-password";

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .module("analysis-common")
        .module("x-pack-metering-usage-store")
        .feature(FeatureFlag.METERING_USAGE_STORE)
        .setting("xpack.security.enabled", "true")
        .setting("xpack.security.http.ssl.enabled", "false")
        .rolesFile(Resource.fromString("""
            monitor_only:
              cluster: [ monitor ]
            """))
        .user("test_admin", PASSWORD, "superuser", false)
        .user("kibana_user", PASSWORD, "kibana_system", false)
        .user("monitor_user", PASSWORD, "monitor_only", false)
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected Settings restClientSettings() {
        return restAdminSettings();
    }

    @Override
    protected Settings restAdminSettings() {
        return Settings.builder().put(ThreadContext.PREFIX + ".Authorization", basicAuth("test_admin")).build();
    }

    public void testKibanaSystemWrites() throws IOException {
        Response response = client().performRequest(write(basicAuth("kibana_user"), validBatch()));
        assertThat(response.getStatusLine().getStatusCode(), equalTo(201));
        assertThat(response.getEntity() == null ? 0L : response.getEntity().getContentLength(), equalTo(0L));
    }

    public void testKibanaServiceAccountWrites() throws IOException {
        Response token = adminClient().performRequest(
            new Request("POST", "/_security/service/elastic/kibana/credential/token/" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT))
        );
        @SuppressWarnings("unchecked")
        String value = ((Map<String, String>) entityAsMap(token).get("token")).get("value");
        Response response = client().performRequest(write("Bearer " + value, validBatch()));
        assertThat(response.getStatusLine().getStatusCode(), equalTo(201));
    }

    public void testMonitorIsForbidden() {
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> client().performRequest(write(basicAuth("monitor_user"), validBatch()))
        );
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(e.getMessage(), containsString("cluster:admin/xpack/metering/usage/write"));
    }

    public void testAnInvalidBatchIsABadRequest() {
        String invalid = validBatch().replace("\"quantity\": 3", "\"quantity\": -3");
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> client().performRequest(write(basicAuth("kibana_user"), invalid))
        );
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString("failed to parse usage record [0]"));
        assertThat(e.getMessage(), containsString("must be an integer of at least 0"));
    }

    private static Request write(String authorization, String body) {
        Request request = new Request("POST", "/_metering/usage");
        request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", authorization));
        request.setJsonEntity(body);
        return request;
    }

    private static String validBatch() {
        String now = Instant.now().toString();
        return Strings.format("""
            [{"id": "%s", "usage_timestamp": "%s", "creation_timestamp": "%s",
              "usage": {"type": "workflows", "quantity": 3}, "source": {"id": "kibana-1", "instance_group_id": "cluster-1"}}]
            """, randomUUID(), now, now);
    }

    private static String basicAuth(String user) {
        return basicAuthHeaderValue(user, new SecureString(PASSWORD.toCharArray()));
    }
}
