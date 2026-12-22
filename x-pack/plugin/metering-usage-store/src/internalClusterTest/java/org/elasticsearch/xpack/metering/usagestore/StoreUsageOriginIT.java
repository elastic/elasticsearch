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
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.SecurityIntegTestCase;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.elasticsearch.xpack.core.security.user.User;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Internal callers execute {@link StoreUsageAction} with the metering origin, which security must know: from a thread without a user,
 * as a scheduled reporter does, and from within a user's request, where a call without the origin is authorized as that user.q
 */
public class StoreUsageOriginIT extends SecurityIntegTestCase {

    private static final String USER = "monitor_user";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        Collection<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MeteringUsageStorePlugin.class);
        return plugins;
    }

    @Override
    protected String configRoles() {
        return super.configRoles() + """

            monitor_only:
              cluster: [ monitor ]
            """;
    }

    public void testAllowedWithTheMeteringOrigin() {
        Client client = internalCluster().getInstance(Client.class);
        try (ThreadContext.StoredContext ignored = client.threadPool().getThreadContext().stashContext()) {
            assertThat(writeWithMeteringOrigin(client), sameInstance(ActionResponse.Empty.INSTANCE));
        }
    }

    public void testAllowedWithTheMeteringOriginInAUserRequest() throws IOException {
        Client client = internalCluster().getInstance(Client.class);
        try (ThreadContext.StoredContext ignored = stashAsUser(client)) {
            assertThat(writeWithMeteringOrigin(client), sameInstance(ActionResponse.Empty.INSTANCE));
        }
    }

    public void testDeniedWithoutAnOriginInAUserRequest() throws IOException {
        Client client = internalCluster().getInstance(Client.class);
        try (ThreadContext.StoredContext ignored = stashAsUser(client)) {
            ElasticsearchSecurityException e = expectThrows(
                ElasticsearchSecurityException.class,
                () -> client.execute(StoreUsageAction.INSTANCE, request()).actionGet()
            );
            assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
            assertThat(e.getMessage(), containsString("[" + StoreUsageAction.NAME + "] is unauthorized for user [" + USER + "]"));
        }
    }

    private static ActionResponse.Empty writeWithMeteringOrigin(Client client) {
        Client meteringClient = new OriginSettingClient(client, StoreUsageAction.METERING_ORIGIN);
        return meteringClient.execute(StoreUsageAction.INSTANCE, request()).actionGet();
    }

    /** A context as within a request of a user who may not write usage, such as a query that meters its usage. */
    private static ThreadContext.StoredContext stashAsUser(Client client) throws IOException {
        ThreadContext threadContext = client.threadPool().getThreadContext();
        ThreadContext.StoredContext stored = threadContext.stashContext();
        AuthenticationTestHelper.builder().realm().user(new User(USER, "monitor_only")).build(false).writeToContext(threadContext);
        return stored;
    }

    private static StoreUsageAction.Request request() {
        return new StoreUsageAction.Request(List.of(new StoreUsageAction.UsageRecord(randomUUID(), Instant.now(), "workflows", null, 1)));
    }
}
