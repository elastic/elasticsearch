/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.plugins.Plugin.PluginServices;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests {@link StoreLocalSinkFactory}: the store is found through its flag, and the publisher it builds writes to the store action. */
public class StoreLocalSinkFactoryTests extends ESTestCase {

    public void testTheStoreIsAvailableOnlyWhenItsFlagIsOn() {
        // The factory reads nothing from the services to answer; PluginServices is an interface with sixteen accessors, none needed here.
        PluginServices services = mock(PluginServices.class);
        assertThat(new StoreLocalSinkFactory(() -> true).isAvailable(services), equalTo(true));
        assertThat(new StoreLocalSinkFactory(() -> false).isAvailable(services), equalTo(false));
    }

    public void testTheCreatedPublisherWritesTheRecordsToTheStoreActionWithTheMeteringOrigin() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try (NodeEnvironment nodeEnvironment = newNodeEnvironment()) {
            List<StoreUsageAction.Request> requests = new ArrayList<>();
            List<String> origins = new ArrayList<>();
            NoOpClient client = new NoOpClient(threadPool) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    requests.add((StoreUsageAction.Request) request);
                    origins.add(threadPool().getThreadContext().getTransient(ThreadContext.ACTION_ORIGIN_TRANSIENT_NAME));
                    // The store answers an empty response.
                    @SuppressWarnings("unchecked") // the only action sent is the store's, whose response is ActionResponse.Empty
                    Response response = (Response) ActionResponse.Empty.INSTANCE;
                    listener.onResponse(response);
                }
            };
            // PluginServices has sixteen accessors and the factory reads two: the client and the node environment, both real here.
            PluginServices services = mock(PluginServices.class);
            when(services.client()).thenReturn(client);
            when(services.nodeEnvironment()).thenReturn(nodeEnvironment);

            UsageReportingSettings settings = UsageReportingSettings.of(
                Settings.builder().put(UsageReportingSettings.ENABLED.getKey(), true).build()
            );
            try (
                UsagePublisher publisher = new StoreLocalSinkFactory(() -> true).create(settings, UsageReportingMetrics.noop(), services)
            ) {
                assertThat(publisher, instanceOf(StoreUsagePublisher.class));
                Instant now = Instant.parse("2026-12-22T10:00:00Z");
                UsageRecord record = new UsageRecord(
                    "es_esql_external_sources_cpu:n:n:1",
                    now,
                    now.plusSeconds(300),
                    UsageTypes.EXTERNAL_SOURCES_CPU,
                    42,
                    300,
                    Map.of(),
                    null,
                    SourceIdentity.local(nodeEnvironment.nodeId())
                );
                PublishResult result = publisher.publish(List.of(record));
                assertThat(result.acceptedIds(), equalTo(Set.of(record.id())));
                assertThat(result.failures(), empty());
            }
            assertThat(origins, contains(StoreUsageAction.METERING_ORIGIN));
            assertThat(requests.get(0).records().get(0).quantity(), equalTo(42L));
        } finally {
            terminate(threadPool);
        }
    }
}
