/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.SecurityIntegTestCase;
import org.elasticsearch.test.SecuritySettingsSource;
import org.elasticsearch.xpack.core.security.action.service.CreateServiceAccountTokenAction;
import org.elasticsearch.xpack.core.security.action.service.CreateServiceAccountTokenRequest;
import org.elasticsearch.xpack.core.security.action.service.CreateServiceAccountTokenResponse;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.test.SecuritySettingsSourceField.TEST_PASSWORD_SECURE_STRING;
import static org.elasticsearch.xpack.core.security.authc.support.UsernamePasswordToken.basicAuthHeaderValue;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@link StoreUsageAction} with security: Kibana writes, as {@code kibana_system} or as its service account; no cluster privilege,
 * not even {@code all}, grants the write, as it is an index action on {@link StoreUsageAction#USAGE_INDEX}. With the system index
 * descriptor registered, the index is restricted, so even {@code superuser} is denied: its {@code all} does not cover restricted
 * indices.
 */
public class StoreUsageIT extends SecurityIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        Collection<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MeteringUsageStorePlugin.class);
        return plugins;
    }

    @Override
    protected String configUsers() {
        String password = SecuritySettingsSource.TEST_PASSWORD_HASHED;
        return super.configUsers()
            + "kibana_user:"
            + password
            + "\nmonitor_user:"
            + password
            + "\ncluster_admin:"
            + password
            + "\nroot_admin:"
            + password
            + "\n";
    }

    @Override
    protected String configUsersRoles() {
        return super.configUsersRoles() + """
            kibana_system:kibana_user
            monitor_only:monitor_user
            cluster_all:cluster_admin
            superuser:root_admin
            """;
    }

    @Override
    protected String configRoles() {
        return super.configRoles() + """

            monitor_only:
              cluster: [ monitor ]
            cluster_all:
              cluster: [ all ]
            """;
    }

    public void testKibanaSystemWrites() {
        assertThat(write(clientAs("kibana_user")), sameInstance(ActionResponse.Empty.INSTANCE));
    }

    public void testKibanaServiceAccountWrites() {
        CreateServiceAccountTokenResponse token = client().execute(
            CreateServiceAccountTokenAction.INSTANCE,
            new CreateServiceAccountTokenRequest("elastic", "kibana", randomAlphaOfLength(8).toLowerCase(Locale.ROOT))
        ).actionGet();
        Client kibana = client().filterWithHeader(Map.of("Authorization", "Bearer " + token.getValue()));
        assertThat(write(kibana), sameInstance(ActionResponse.Empty.INSTANCE));
    }

    public void testMonitorIsForbidden() {
        assertForbidden("monitor_user");
    }

    public void testClusterAllIsForbidden() {
        assertForbidden("cluster_admin");
    }

    /** {@code superuser} has {@code all} on every index, but {@link StoreUsageAction#USAGE_INDEX} is restricted: a system index. */
    public void testSuperuserIsForbidden() {
        assertForbidden("root_admin");
    }

    private void assertForbidden(String user) {
        ElasticsearchSecurityException e = expectThrows(ElasticsearchSecurityException.class, () -> write(clientAs(user)));
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(e.getMessage(), containsString("[" + StoreUsageAction.NAME + "] is unauthorized for user [" + user + "]"));
    }

    private static ActionResponse.Empty write(Client client) {
        StoreUsageAction.Request request = new StoreUsageAction.Request(
            List.of(new StoreUsageAction.UsageRecord(randomUUID(), Instant.now(), "workflows", randomBoolean() ? "managed" : null, 3))
        );
        return client.execute(StoreUsageAction.INSTANCE, request).actionGet();
    }

    private Client clientAs(String user) {
        return client().filterWithHeader(Map.of("Authorization", basicAuthHeaderValue(user, TEST_PASSWORD_SECURE_STRING)));
    }
}
