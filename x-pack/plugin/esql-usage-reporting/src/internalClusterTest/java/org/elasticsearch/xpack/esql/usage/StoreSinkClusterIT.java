/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.GraalVMThreadsFilter;
import org.elasticsearch.test.JnaCleanerThreadsFilter;
import org.elasticsearch.test.NettyGlobalThreadsFilter;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.usage.testfixture.FakeUsageApi;
import org.elasticsearch.xpack.metering.usagestore.MeteringUsageStorePlugin;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.startsWith;

/**
 * A node with the usage store plugin and this plugin, where no Usage API setting is set: the batch of the reporter must arrive at the
 * store's action, with the metering origin. The flag of the store is turned on by the build of this source set. The store persists
 * nothing yet, so what the store does with the records is not checked; an {@link ActionFilter} observes the call instead.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
@ThreadLeakFilters(
    filters = {
        GraalVMThreadsFilter.class,
        NettyGlobalThreadsFilter.class,
        JnaCleanerThreadsFilter.class,
        HttpUsagePublisherTests.JdkHttpClientThreadFilter.class }
)
public class StoreSinkClusterIT extends ESIntegTestCase {

    /** What the filter saw of each call to the store action; static because every node of the cluster has its own plugin instance. */
    private static final List<ObservedCall> calls = new CopyOnWriteArrayList<>();

    private record ObservedCall(String origin, List<StoreUsageAction.UsageRecord> records) {}

    /** Observes the calls to the store action and lets them through. */
    public static class ObservingPlugin extends Plugin implements ActionPlugin {
        private ThreadContext threadContext;

        @Override
        public Collection<?> createComponents(PluginServices services) {
            threadContext = services.threadPool().getThreadContext();
            return List.of();
        }

        @Override
        public List<ActionFilter> getActionFilters() {
            return List.of(new ActionFilter.Simple() {
                @Override
                public int order() {
                    return Integer.MIN_VALUE;
                }

                @Override
                protected boolean apply(String action, ActionRequest request, ActionListener<?> listener) {
                    if (request instanceof StoreUsageAction.Request store) {
                        calls.add(
                            new ObservedCall(threadContext.getTransient(ThreadContext.ACTION_ORIGIN_TRANSIENT_NAME), store.records())
                        );
                    }
                    return true;
                }
            });
        }
    }

    private static FakeUsageApi api;

    @BeforeClass
    public static void startApi() throws Exception {
        api = FakeUsageApi.start();
    }

    @AfterClass
    public static void stopApi() {
        api.close();
    }

    @Before
    @After
    public void resetObservations() {
        calls.clear();
        api.reset();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(LocalStateEsqlUsageReporting.class, MeteringUsageStorePlugin.class, ObservingPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(UsageReportingSettings.ENABLED.getKey(), true)
            .put(UsageReportingSettings.PERIOD.getKey(), "1s")
            .build();
    }

    private void recordQuery(String node, long cpuMillis) {
        LocalStateEsqlUsageReporting local = internalCluster().getInstance(PluginsService.class, node)
            .filterPlugins(LocalStateEsqlUsageReporting.class)
            .findFirst()
            .orElseThrow();
        new UsageListener(local.usagePlugin()).onQueryCompleted(Map.of(QueryMetricsListener.CPU_NANOS, cpuMillis * 1_000_000L));
    }

    public void testTheReportersBatchArrivesAtTheStoreActionWithTheMeteringOrigin() throws Exception {
        String node = internalCluster().startNode();
        String nodeId = internalCluster().getInstance(NodeEnvironment.class, node).nodeId();

        recordQuery(node, 5);

        assertBusy(() -> assertThat(calls, hasSize(1)));
        ObservedCall call = calls.get(0);
        assertThat(call.origin(), equalTo(StoreUsageAction.METERING_ORIGIN));
        assertThat(call.records(), hasSize(1));
        StoreUsageAction.UsageRecord record = call.records().get(0);
        assertThat(record.type(), equalTo(UsageTypes.EXTERNAL_SOURCES_CPU));
        assertThat(record.quantity(), equalTo(5L));
        assertThat(record.id(), startsWith(UsageTypes.EXTERNAL_SOURCES_CPU + ":" + nodeId + ":" + nodeId + ":"));
    }

    public void testWithUsageApiSettingsTheStoreIsNotCalled() throws Exception {
        String node = internalCluster().startNode(api.pluginSettings());

        recordQuery(node, 5);

        assertBusy(() -> assertThat(api.requests(), hasSize(1)));
        assertThat("the Usage API was chosen: the store never sees a call", calls, empty());
    }
}
