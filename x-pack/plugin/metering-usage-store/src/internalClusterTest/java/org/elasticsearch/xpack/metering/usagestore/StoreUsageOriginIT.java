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

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Internal callers execute {@link StoreUsageAction} from a thread without a user, as a scheduled reporter does: allowed with the
 * metering origin, which security must know, and denied without it.
 */
public class StoreUsageOriginIT extends SecurityIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        Collection<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MeteringUsageStorePlugin.class);
        return plugins;
    }

    public void testAllowedWithTheMeteringOrigin() {
        Client client = internalCluster().getInstance(Client.class);
        try (ThreadContext.StoredContext ignored = client.threadPool().getThreadContext().stashContext()) {
            Client meteringClient = new OriginSettingClient(client, StoreUsageAction.METERING_ORIGIN);
            ActionResponse.Empty response = meteringClient.execute(StoreUsageAction.INSTANCE, request()).actionGet();
            assertThat(response, sameInstance(ActionResponse.Empty.INSTANCE));
        }
    }

    public void testDeniedWithoutAnOrigin() {
        Client client = internalCluster().getInstance(Client.class);
        try (ThreadContext.StoredContext ignored = client.threadPool().getThreadContext().stashContext()) {
            ElasticsearchSecurityException e = expectThrows(
                ElasticsearchSecurityException.class,
                () -> client.execute(StoreUsageAction.INSTANCE, request()).actionGet()
            );
            assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
            assertThat(e.getMessage(), containsString("[" + StoreUsageAction.NAME + "] is unauthorized for user [_system]"));
        }
    }

    private static StoreUsageAction.Request request() {
        return new StoreUsageAction.Request(List.of(new StoreUsageAction.UsageRecord("workflows", randomUUID(), Instant.now(), 1)));
    }
}
