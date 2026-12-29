/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.SecurityIntegTestCase;
import org.elasticsearch.test.SecuritySettingsSource;
import org.elasticsearch.xpack.core.security.action.service.CreateServiceAccountTokenAction;
import org.elasticsearch.xpack.core.security.action.service.CreateServiceAccountTokenRequest;
import org.elasticsearch.xpack.core.security.action.service.CreateServiceAccountTokenResponse;
import org.elasticsearch.xpack.metering.usagestore.transport.GetUsageTotalsAction;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.test.SecuritySettingsSourceField.TEST_PASSWORD_SECURE_STRING;
import static org.elasticsearch.xpack.core.security.authc.support.UsernamePasswordToken.basicAuthHeaderValue;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@link GetUsageTotalsAction} with security: Kibana reads, as {@code kibana_system} or as its service account, and so do
 * {@code superuser} and anyone with {@code manage}; {@code monitor} doesn't.
 */
public class GetUsageTotalsIT extends SecurityIntegTestCase {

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
            + "superuser_user:"
            + password
            + "\nkibana_user:"
            + password
            + "\nmanage_user:"
            + password
            + "\nmonitor_user:"
            + password
            + "\n";
    }

    @Override
    protected String configUsersRoles() {
        return super.configUsersRoles() + """
            superuser:superuser_user
            kibana_system:kibana_user
            manage_only:manage_user
            monitor_only:monitor_user
            """;
    }

    @Override
    protected String configRoles() {
        return super.configRoles() + """

            manage_only:
              cluster: [ manage ]
            monitor_only:
              cluster: [ monitor ]
            """;
    }

    public void testSuperuserReads() {
        assertEmptyTotals(totals(clientAs("superuser_user"), null, null), null, null);
    }

    public void testKibanaSystemReads() {
        assertEmptyTotals(totals(clientAs("kibana_user"), null, null), null, null);
    }

    public void testKibanaServiceAccountReads() {
        CreateServiceAccountTokenResponse token = client().execute(
            CreateServiceAccountTokenAction.INSTANCE,
            new CreateServiceAccountTokenRequest("elastic", "kibana", randomAlphaOfLength(8).toLowerCase(Locale.ROOT))
        ).actionGet();
        Client kibana = client().filterWithHeader(Map.of("Authorization", "Bearer " + token.getValue()));
        assertEmptyTotals(totals(kibana, null, null), null, null);
    }

    /** {@code manage} includes every cluster action. */
    public void testManageReads() {
        assertEmptyTotals(totals(clientAs("manage_user"), null, null), null, null);
    }

    public void testMonitorIsForbidden() {
        ElasticsearchSecurityException e = expectThrows(
            ElasticsearchSecurityException.class,
            () -> totals(clientAs("monitor_user"), null, null)
        );
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(e.getMessage(), containsString("[" + GetUsageTotalsAction.NAME + "] is unauthorized for user [monitor_user]"));
    }

    public void testTheRangeIsEchoed() {
        LocalDate since = LocalDate.of(2027, 1, 1);
        LocalDate until = LocalDate.of(2028, 1, 1);
        assertEmptyTotals(totals(clientAs("kibana_user"), since, until), since, until);
    }

    /** A malformed date never gets this far: the REST handler rejects it. */
    public void testAnEmptyRangeIsABadRequest() {
        LocalDate day = LocalDate.of(2027, 1, 1);
        ActionRequestValidationException e = expectThrows(
            ActionRequestValidationException.class,
            () -> totals(clientAs("kibana_user"), day, day)
        );
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString("[until] must be after [since]"));
    }

    /** Nothing is read yet: the answer names the cluster's own UUID, echoes the range and holds no instance groups. */
    private void assertEmptyTotals(GetUsageTotalsAction.Response response, @Nullable LocalDate since, @Nullable LocalDate until) {
        assertThat(response.clusterUuid(), equalTo(clusterService().state().metadata().clusterUUID()));
        assertThat(response.since(), equalTo(since));
        assertThat(response.until(), equalTo(until));
        assertThat(response.instanceGroups(), anEmptyMap());
    }

    private static GetUsageTotalsAction.Response totals(Client client, @Nullable LocalDate since, @Nullable LocalDate until) {
        return client.execute(GetUsageTotalsAction.INSTANCE, new GetUsageTotalsAction.Request(since, until)).actionGet();
    }

    private Client clientAs(String user) {
        return client().filterWithHeader(Map.of("Authorization", basicAuthHeaderValue(user, TEST_PASSWORD_SECURE_STRING)));
    }
}
