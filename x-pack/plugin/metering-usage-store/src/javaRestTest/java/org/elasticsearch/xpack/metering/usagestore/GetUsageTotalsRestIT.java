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
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.FeatureFlag;
import org.elasticsearch.test.cluster.util.resource.Resource;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code GET /_metering/usage/_totals} with security: Kibana reads, as {@code kibana_system} or as its service account, and so do
 * {@code superuser} and anyone with {@code manage}; {@code monitor} doesn't.
 */
public class GetUsageTotalsRestIT extends ESRestTestCase {

    private static final String PASSWORD = "secret-test-password";

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .module("analysis-common")
        .module("x-pack-metering-usage-store")
        .feature(FeatureFlag.METERING_USAGE_STORE)
        .setting("xpack.security.enabled", "true")
        .setting("xpack.security.http.ssl.enabled", "false")
        .rolesFile(Resource.fromString("""
            manage_only:
              cluster: [ manage ]
            monitor_only:
              cluster: [ monitor ]
            """))
        .user("test_admin", PASSWORD, "superuser", false)
        .user("kibana_user", PASSWORD, "kibana_system", false)
        .user("manage_user", PASSWORD, "manage_only", false)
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

    public void testSuperuserReads() throws IOException {
        assertEmptyTotals(client().performRequest(totals(basicAuth("test_admin"))), null, null);
    }

    public void testKibanaSystemReads() throws IOException {
        assertEmptyTotals(client().performRequest(totals(basicAuth("kibana_user"))), null, null);
    }

    public void testKibanaServiceAccountReads() throws IOException {
        Response token = adminClient().performRequest(
            new Request("POST", "/_security/service/elastic/kibana/credential/token/" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT))
        );
        @SuppressWarnings("unchecked")
        String value = ((Map<String, String>) entityAsMap(token).get("token")).get("value");
        assertEmptyTotals(client().performRequest(totals("Bearer " + value)), null, null);
    }

    /** {@code manage} includes every cluster action. */
    public void testManageReads() throws IOException {
        assertEmptyTotals(client().performRequest(totals(basicAuth("manage_user"))), null, null);
    }

    public void testMonitorIsForbidden() {
        ResponseException e = expectThrows(ResponseException.class, () -> client().performRequest(totals(basicAuth("monitor_user"))));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(e.getMessage(), containsString("cluster:admin/xpack/metering/usage/totals"));
    }

    /** The range is echoed in UTC. The client has to encode the {@code +} of an offset, as this one does. */
    public void testTheRangeIsEchoed() throws IOException {
        Request request = totals(basicAuth("kibana_user"));
        request.addParameter("since", "2027-01-01T01:00:00+01:00");
        request.addParameter("until", "2028-01-01T00:00:00Z");
        assertEmptyTotals(client().performRequest(request), "2027-01-01T00:00:00Z", "2028-01-01T00:00:00Z");
    }

    public void testAMalformedRangeIsABadRequest() {
        Request malformed = totals(basicAuth("kibana_user"));
        malformed.addParameter("since", "2027-01-01");
        ResponseException e = expectThrows(ResponseException.class, () -> client().performRequest(malformed));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString("[since] must be an RFC 3339 date-time"));

        Request empty = totals(basicAuth("kibana_user"));
        empty.addParameter("since", "2027-01-01T00:00:00Z");
        empty.addParameter("until", "2027-01-01T00:00:00Z");
        e = expectThrows(ResponseException.class, () -> client().performRequest(empty));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString("[until] must be after [since]"));
    }

    /** Nothing is read yet: the answer names the cluster's own UUID, echoes the range and holds no instance groups. */
    private void assertEmptyTotals(Response response, String since, String until) throws IOException {
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        // not Map.of, which takes no null for an absent end of the range
        Map<String, Object> expected = new HashMap<>();
        expected.put("cluster_uuid", clusterUuid());
        expected.put("since", since);
        expected.put("until", until);
        expected.put("instance_groups", Map.of());
        assertThat(entityAsMap(response), equalTo(expected));
    }

    private String clusterUuid() throws IOException {
        return (String) entityAsMap(adminClient().performRequest(new Request("GET", "/"))).get("cluster_uuid");
    }

    private static Request totals(String authorization) {
        Request request = new Request("GET", "/_metering/usage/_totals");
        request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", authorization));
        return request;
    }

    private static String basicAuth(String user) {
        return basicAuthHeaderValue(user, new SecureString(PASSWORD.toCharArray()));
    }
}
