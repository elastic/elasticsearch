/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.storage;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.metering.usagestore.MeteringUsageStorePlugin;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;
import org.elasticsearch.xpack.metering.usagestore.transport.GetUsageTotalsAction;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

/**
 * Write then read through {@link IndexUsageRecordStore}: totals and first usage against the real index and aggregations.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class IndexUsageRecordStoreIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MeteringUsageStorePlugin.class);
    }

    public void testAMissingIndexIsNoUsage() throws Exception {
        assertThat(read(readyStore(), null, null), anEmptyMap());
    }

    public void testAnEmptyIndexIsNoUsage() throws Exception {
        IndexUsageRecordStore store = readyStore();
        write(store, List.of(new StoreUsageAction.UsageRecord("seed", Instant.parse("2027-01-01T12:00:00Z"), "workflows", null, 1)));
        clearUsageIndex();
        assertThat(read(store, null, null), anEmptyMap());
    }

    public void testReadTotalsAfterWrite() throws Exception {
        IndexUsageRecordStore store = readyStore();
        // 2027-01-01T00:30+02:00 is still 2026-12-31 in UTC; the next record is on 2027-01-01 UTC
        write(
            store,
            List.of(
                new StoreUsageAction.UsageRecord("wf-1", Instant.parse("2027-01-01T00:30:00+02:00"), "workflows", "managed", 3),
                new StoreUsageAction.UsageRecord("wf-2", Instant.parse("2027-01-01T12:00:00Z"), "workflows", null, 7),
                new StoreUsageAction.UsageRecord("ab-1", Instant.parse("2027-01-02T08:00:00Z"), "agent_builder", null, 2)
            )
        );
        refresh();

        String clusterUUID = clusterService().state().metadata().clusterUUID();
        assertThat(
            read(store, null, null),
            equalTo(
                Map.of(
                    clusterUUID,
                    Map.of(
                        "workflows",
                        new GetUsageTotalsAction.UsageTotal(10, LocalDate.of(2026, 12, 31)),
                        "agent_builder",
                        new GetUsageTotalsAction.UsageTotal(2, LocalDate.of(2027, 1, 2))
                    )
                )
            )
        );

        // a resent duplicate is not counted twice
        write(store, List.of(new StoreUsageAction.UsageRecord("wf-2", Instant.parse("2027-01-01T12:00:00Z"), "workflows", null, 7)));
        refresh();
        assertThat(
            read(store, null, null).get(clusterUUID).get("workflows"),
            equalTo(new GetUsageTotalsAction.UsageTotal(10, LocalDate.of(2026, 12, 31)))
        );
    }

    /**
     * {@code [since, until)} at UTC midnight, including records whose wall clock carries a non-UTC offset.
     */
    public void testSinceUntilBoundsWithNonUtcOffsets() throws Exception {
        IndexUsageRecordStore store = readyStore();
        LocalDate since = LocalDate.of(2027, 1, 1);
        LocalDate until = LocalDate.of(2027, 1, 2);
        write(
            store,
            List.of(
                // just before since → 2026-12-31T22:30Z, excluded
                new StoreUsageAction.UsageRecord("before-since", Instant.parse("2027-01-01T00:30:00+02:00"), "workflows", null, 1),
                // at since → 2027-01-01T00:00Z, included
                new StoreUsageAction.UsageRecord("at-since", Instant.parse("2026-12-31T22:00:00-02:00"), "workflows", null, 2),
                // just before until → 2027-01-01T23:59:59.999Z, included
                new StoreUsageAction.UsageRecord("before-until", Instant.parse("2027-01-02T01:59:59.999+02:00"), "workflows", null, 4),
                // at until → 2027-01-02T00:00Z, excluded
                new StoreUsageAction.UsageRecord("at-until", Instant.parse("2027-01-02T00:00:00Z"), "workflows", null, 8)
            )
        );
        refresh();

        String clusterUUID = clusterService().state().metadata().clusterUUID();
        assertThat(
            read(store, since, until),
            equalTo(Map.of(clusterUUID, Map.of("workflows", new GetUsageTotalsAction.UsageTotal(6, LocalDate.of(2027, 1, 1)))))
        );
        // without a range all four count; first_usage is the excluded-by-range "before-since" day
        assertThat(
            read(store, null, null).get(clusterUUID).get("workflows"),
            equalTo(new GetUsageTotalsAction.UsageTotal(15, LocalDate.of(2026, 12, 31)))
        );
    }

    private IndexUsageRecordStore readyStore() throws Exception {
        IndexUsageRecordStore store = new IndexUsageRecordStore(
            internalCluster().getInstance(Client.class),
            internalCluster().getInstance(ClusterService.class)
        );
        createIndex("gate-trigger");
        assertBusy(() -> assertThat(store.ready(), is(true)));
        return store;
    }

    private OriginSettingClient meteringClient() {
        return new OriginSettingClient(client(), StoreUsageAction.METERING_ORIGIN);
    }

    private void refresh() {
        meteringClient().admin().indices().prepareRefresh(StoreUsageAction.USAGE_INDEX).get();
    }

    private void clearUsageIndex() {
        meteringClient().prepareDelete(StoreUsageAction.USAGE_INDEX, "seed").get();
        refresh();
    }

    private static void write(IndexUsageRecordStore store, List<StoreUsageAction.UsageRecord> records) {
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        store.write(records, future);
        future.actionGet(SAFE_AWAIT_TIMEOUT);
    }

    private static Map<String, Map<String, GetUsageTotalsAction.UsageTotal>> read(
        IndexUsageRecordStore store,
        LocalDate since,
        LocalDate until
    ) {
        PlainActionFuture<Map<String, Map<String, GetUsageTotalsAction.UsageTotal>>> future = new PlainActionFuture<>();
        store.read(since, until, future);
        return future.actionGet(SAFE_AWAIT_TIMEOUT);
    }
}
