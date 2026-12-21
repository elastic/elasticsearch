/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.logging.log4j.Level;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.GraalVMThreadsFilter;
import org.elasticsearch.test.JnaCleanerThreadsFilter;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.NettyGlobalThreadsFilter;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.usage.testfixture.FakeUsageApi;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;

/**
 * The plugin on several nodes and across a restart, delivering to one {@link FakeUsageApi} over mutual TLS: what a single node test
 * cannot show. The queries are not run, the listener is called by hand, as in the single node tests of this plugin.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
@ThreadLeakFilters(
    filters = {
        GraalVMThreadsFilter.class,
        NettyGlobalThreadsFilter.class,
        JnaCleanerThreadsFilter.class,
        HttpUsagePublisherTests.JdkHttpClientThreadFilter.class }
)
public class UsageReportingClusterIT extends ESIntegTestCase {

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
    public void resetApi() {
        api.reset();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(LocalStateEsqlUsageReporting.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(api.pluginSettings().build())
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

    private String sourceId(String node) {
        return HostedUsageRecordBuilder.SOURCE_ID_PREFIX + internalCluster().getInstance(NodeEnvironment.class, node).nodeId();
    }

    /**
     * The quantity in milliseconds that the fixture received, by the id of the source (the node) of the record. A record that is
     * sent again counts once: the real API discards the second by id.
     */
    private Map<String, Long> receivedQuantityBySource() {
        Map<String, Long> quantities = new HashMap<>();
        Map<String, Map<String, Object>> seen = new HashMap<>();
        for (FakeUsageApi.ReceivedRequest request : api.requests()) {
            for (Map<String, Object> record : request.records()) {
                Map<String, Object> first = seen.putIfAbsent((String) record.get("id"), record);
                if (first != null) {
                    assertThat("a record that is sent again is the same record", record, equalTo(first));
                    continue;
                }
                @SuppressWarnings("unchecked")
                Map<String, Object> source = (Map<String, Object>) record.get("source");
                @SuppressWarnings("unchecked")
                Map<String, Object> usage = (Map<String, Object>) record.get("usage");
                quantities.merge((String) source.get("id"), ((Number) usage.get("quantity")).longValue(), Long::sum);
            }
        }
        return quantities;
    }

    public void testEveryNodeDeliversItsOwnUsageUnderItsOwnIds() throws Exception {
        String first = internalCluster().startNode();
        String second = internalCluster().startNode();

        recordQuery(first, 5);
        recordQuery(second, 9);

        assertBusy(() -> {
            assertThat(new HashSet<>(api.acceptedRecordIds()).size(), equalTo(2));
            Map<String, Long> bySource = receivedQuantityBySource();
            assertThat(bySource, hasKey(sourceId(first)));
            assertThat(bySource, hasKey(sourceId(second)));
        });

        Map<String, Long> bySource = receivedQuantityBySource();
        assertThat(bySource.get(sourceId(first)), equalTo(5L));
        assertThat(bySource.get(sourceId(second)), equalTo(9L));
        for (FakeUsageApi.ReceivedRequest request : api.requests()) {
            assertThat("the identity that is configured", request.clientSubject(), equalTo(FakeUsageApi.CLIENT_SUBJECT));
        }
    }

    public void testRecordsThatAreStillPendingWhenTheNodeStopsAreFlushed() throws Exception {
        // a period of one hour: no cycle runs before the node stops, unless the test runs across the top of the hour
        assumeFalse("a regular cycle is due within a minute", secondsToTheNextHour() < 60);
        Instant hour = Instant.now().truncatedTo(ChronoUnit.HOURS);
        String node = internalCluster().startNode(Settings.builder().put(UsageReportingSettings.PERIOD.getKey(), "1h"));
        String sourceId = sourceId(node);

        recordQuery(node, 7);
        // a slow host can cross the top of the hour while the node starts, and then a regular cycle is legitimate
        assumeTrue("the hour changed during the test", hour.equals(Instant.now().truncatedTo(ChronoUnit.HOURS)));
        assertThat("nothing is sent before the node stops", api.requests(), empty());

        internalCluster().restartNode(node);

        // the final flush ran while the node stopped, before the restart returned
        assertThat(receivedQuantityBySource().get(sourceId), equalTo(7L));
        assertThat(new HashSet<>(api.acceptedRecordIds()).size(), equalTo(1));
    }

    public void testANodeThatIsNotEnabledOrIsIncompleteSendsNothingAndTheOthersDoNotNoticeIt() throws Exception {
        String reporting = internalCluster().startNode();
        String disabled = internalCluster().startNode(Settings.builder().put(UsageReportingSettings.ENABLED.getKey(), false));
        String incomplete;
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "one error that names the missing identity",
                    EsqlUsageReportingPlugin.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting inactive: * reason=\"configuration\" detail=\"* nothing is reported: *deployment_id*\""
                )
            );
            incomplete = internalCluster().startNode(Settings.builder().put(UsageReportingSettings.DEPLOYMENT_ID.getKey(), ""));
            mockLog.assertAllExpectationsMatched();
        }

        recordQuery(disabled, 3);
        recordQuery(incomplete, 4);
        recordQuery(reporting, 5);
        // two windows of the reporting node have passed once its second record arrives, and the others had their chance in the first
        assertBusy(() -> assertThat(receivedQuantityBySource().get(sourceId(reporting)), equalTo(5L)));
        recordQuery(reporting, 6);
        assertBusy(() -> assertThat(receivedQuantityBySource().get(sourceId(reporting)), equalTo(11L)));

        assertThat(receivedQuantityBySource().keySet(), equalTo(Set.of(sourceId(reporting))));
    }

    private static long secondsToTheNextHour() {
        Instant now = Instant.now();
        return Duration.between(now, now.truncatedTo(ChronoUnit.HOURS).plus(Duration.ofHours(1))).toSeconds();
    }
}
