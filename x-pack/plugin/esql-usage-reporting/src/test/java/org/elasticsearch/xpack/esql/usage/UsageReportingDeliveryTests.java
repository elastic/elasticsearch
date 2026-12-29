/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.test.GraalVMThreadsFilter;
import org.elasticsearch.test.JnaCleanerThreadsFilter;
import org.elasticsearch.test.NettyGlobalThreadsFilter;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.usage.testfixture.FakeUsageApi;
import org.elasticsearch.xpack.esql.usage.testfixture.FakeUsageApi.Behavior;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * How a node with the plugin enabled behaves when the Usage API does not simply accept: each test makes the {@link FakeUsageApi}
 * misbehave in one way that the unit tests of the publisher and the reporter cover in isolation, and shows that the real node, with
 * the real TLS connection and the real schedule, ends in the same place: nothing is lost, nothing changes its id, and what the API
 * rejects for good is dropped without holding back the rest.
 * <p>
 * Like {@link UsageReportingSmokeTests} it calls the listener by hand and has a period of one second; the tests wait with
 * {@code assertBusy} and never sleep.
 */
@ThreadLeakFilters(
    filters = {
        GraalVMThreadsFilter.class,
        NettyGlobalThreadsFilter.class,
        JnaCleanerThreadsFilter.class,
        HttpUsagePublisherTests.JdkHttpClientThreadFilter.class }
)
public class UsageReportingDeliveryTests extends ESSingleNodeTestCase {

    private static final TimeValue REQUEST_TIMEOUT = TimeValue.timeValueSeconds(2);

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

    /**
     * The node is shared by the methods of the class and {@code reset()} clears only the fixture, not the pending records of the
     * reporter: a record that a failed test left pending would be delivered during the next one and break its assertions on ids.
     * So the fixture accepts, and the next test starts when the reporter has been quiet for more than two periods.
     */
    @After
    public void waitUntilTheReporterIsQuiet() throws Exception {
        // accept from now on and forget one-shot behaviors that a failed test left queued
        api.reset();
        int[] seen = { -1 };
        long[] since = { System.nanoTime() };
        assertBusy(() -> {
            int now = api.requests().size();
            if (now != seen[0]) {
                seen[0] = now;
                since[0] = System.nanoTime();
            }
            assertThat(
                "a request arrived recently",
                System.nanoTime() - since[0],
                greaterThanOrEqualTo(TimeValue.timeValueMillis(2500).nanos())
            );
        }, 30, TimeUnit.SECONDS);
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(LocalStateEsqlUsageReporting.class);
    }

    @Override
    protected Settings nodeSettings() {
        return Settings.builder()
            .put(super.nodeSettings())
            .put(api.pluginSettings().build())
            .put(UsageReportingSettings.ENABLED.getKey(), true)
            .put(UsageReportingSettings.PERIOD.getKey(), "1s")
            .put(UsageReportingSettings.REQUEST_TIMEOUT.getKey(), REQUEST_TIMEOUT.getStringRep())
            .build();
    }

    private void recordQuery(long cpuMillis) {
        LocalStateEsqlUsageReporting local = getInstanceFromNode(PluginsService.class).filterPlugins(LocalStateEsqlUsageReporting.class)
            .findFirst()
            .orElseThrow();
        new UsageListener(local.usagePlugin()).onQueryCompleted(Map.of(QueryMetricsListener.CPU_NANOS, cpuMillis * 1_000_000L));
    }

    public void testAnotherCertificateIsRefusedWithoutLosingTheRecordsAndTheSameIdsAreDeliveredWhenItIsAccepted() throws Exception {
        // the node presents client.crt; the fixture only accepts the other certificate, as with a certificate that Cloud has not enrolled
        api.setBehavior(Behavior.acceptOnlyClient(FakeUsageApi.OTHER_CLIENT_SUBJECT));
        recordQuery(4);

        assertBusy(() -> assertThat("the batch is tried at every cycle", api.receivedRecordIds().size(), greaterThanOrEqualTo(2)));
        assertThat("nothing is accepted", api.acceptedRecordIds(), empty());

        api.setBehavior(Behavior.CREATED);

        assertBusy(() -> assertThat(api.acceptedRecordIds(), not(empty())));
        assertThat("the records that were refused are the ones delivered", distinct(api.receivedRecordIds()).size(), equalTo(1));
        assertThat(distinct(api.acceptedRecordIds()), equalTo(distinct(api.receivedRecordIds())));
        assertThat(api.requests().get(0).clientSubject(), equalTo(FakeUsageApi.CLIENT_SUBJECT));
    }

    public void testARecordThatTheUsageApiRejectsIsDroppedAndTheOthersOfTheBatchAreAccepted() throws Exception {
        // hold the first window's record: the Usage API does not accept anything yet
        api.setBehavior(Behavior.always(503));
        recordQuery(4);
        assertBusy(() -> assertThat(api.receivedRecordIds(), not(empty())));
        String doomed = api.receivedRecordIds().get(0);

        // a record of a later window joins it in the same batch
        recordQuery(6);
        assertBusy(() -> assertThat(distinct(api.receivedRecordIds()).size(), equalTo(2)));
        String good = distinct(api.receivedRecordIds()).stream().filter(id -> id.equals(doomed) == false).findFirst().orElseThrow();

        api.clearRequests();
        api.setBehavior(Behavior.rejectRecord(doomed));

        assertBusy(() -> assertThat(api.acceptedRecordIds(), hasItem(good)));
        assertThat("the rejected record is never accepted", api.acceptedRecordIds().contains(doomed), equalTo(false));
        int requestsAfterAcceptance = api.requests().size();

        // a record of another window goes through after the drop: the cycle goes on and the rejected record is not sent again
        recordQuery(8);
        assertBusy(() -> assertThat(api.acceptedRecordIds().size(), greaterThanOrEqualTo(2)));
        List<String> sentAfterTheDrop = api.requests()
            .subList(requestsAfterAcceptance, api.requests().size())
            .stream()
            .flatMap(r -> r.recordIds().stream())
            .toList();
        assertThat(sentAfterTheDrop, not(hasItem(doomed)));
    }

    public void testARecordThatTheUsageApiStoredButDidNotAnswerIsSentAgainWithTheSameId() throws Exception {
        // the first two requests are stored and their answers lost; the third is answered, which ends the record
        api.enqueue(Behavior.acceptThenDropConnection(), Behavior.acceptThenDropConnection());
        recordQuery(5);

        assertBusy(() -> assertThat(api.acceptedRecordIds().size(), equalTo(3)));

        assertThat("every send carries the same id", distinct(api.receivedRecordIds()).size(), equalTo(1));
        assertThat("three sends", api.receivedRecordIds().size(), equalTo(3));
        // the fixture does not deduplicate, so it stored the same record three times; the real API discards all but the first by id
        assertThat("one record in the billing view", distinct(api.acceptedRecordIds()).size(), equalTo(1));
    }

    public void testAnAnswerBeyondTheRequestTimeoutLeavesTheRecordsPendingAndTheyAreDelivered() throws Exception {
        // the fixture takes longer than the request timeout once (and stores the batch late, as a real server that is merely slow would)
        TimeValue slow = TimeValue.timeValueMillis(REQUEST_TIMEOUT.millis() * 2);
        api.enqueue(Behavior.slow(slow));
        recordQuery(5);

        // one request for the slow answer that the client gave up, one for the retry; the slow one stores its batch late
        assertBusy(() -> assertThat(api.acceptedRecordIds().size(), greaterThanOrEqualTo(2)), 30, TimeUnit.SECONDS);

        assertThat("the retry has the id of the request that timed out", distinct(api.receivedRecordIds()).size(), equalTo(1));
        assertThat(api.receivedRecordIds().size(), greaterThanOrEqualTo(2));
    }

    private static Set<String> distinct(List<String> ids) {
        return new HashSet<>(ids);
    }
}
