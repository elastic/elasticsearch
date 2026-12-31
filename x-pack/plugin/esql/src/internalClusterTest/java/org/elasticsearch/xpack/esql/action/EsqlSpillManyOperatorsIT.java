/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.GroupedLimitOperator;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.compute.operator.topn.GroupedTopNOperatorStatus;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.spill.SpillSettings;
import org.elasticsearch.xpack.esql.spill.disk.DiskSpillPlugin;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

/**
 * Queries whose state is spread over the operators of several data drivers, each of them small. Together the operators
 * need more than the request breaker has room for, and none of them ever holds the 16 MB an operator has to hold by
 * default before it may spill: the breaker's limit is reached long before, or the operator's whole input is less.
 * They spill all the same, at their share of the query's budget, and the queries complete with every row. With the
 * default minimum alone they trip the breaker with nothing spilled.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class EsqlSpillManyOperatorsIT extends AbstractEsqlIntegTestCase {
    private static final int DATA_DRIVERS = 3;

    private static final String GROUPS_INDEX = "many_groups";
    /** Every document is a group of its own: about 45 MB of grouped Top-N state on the data drivers together. */
    private static final int GROUPS = 150_000;

    private static final String KEYS_INDEX = "wide_keys";
    /**
     * Keys of a kilobyte, every one of them in every shard: 14 MB of keys a LIMIT BY operator, on each of the data
     * drivers, in the node's reduction and on the coordinator, which all hold them at once as the rows stream.
     */
    private static final int KEYS = 14_000;
    private static final String KEY_PADDING = "x".repeat(1000);

    /**
     * The ES|QL plugin of the test cluster takes the spill store providers from the extension loader, which the base
     * test plugin bypasses; the loader finds the disk module installed next to it.
     */
    public static class EsqlPluginWithSpill extends EsqlPluginWithEnterpriseOrTrialLicense {
        @Override
        public void loadExtensions(ExtensionLoader loader) {
            loadSpillStoreProviders(loader);
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>();
        for (Class<? extends Plugin> plugin : super.nodePlugins()) {
            plugins.add(plugin == EsqlPluginWithEnterpriseOrTrialLicense.class ? EsqlPluginWithSpill.class : plugin);
        }
        plugins.add(DiskSpillPlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (SpillSettings.ESQL_SPILL_FEATURE_FLAG.isEnabled()) {
            // registered behind the flag only; a release build would refuse the setting before the test could skip
            settings.put(SpillSettings.ENABLED.getKey(), true);
        }
        // a breaker with a limit, which each test sets to what its query is to be short of
        return settings.put(
            HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(),
            HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getDefault(Settings.EMPTY)
        ).build();
    }

    @Before
    public void setupIndices() {
        assumeTrue("the spill flag is on in snapshot builds", SpillSettings.ESQL_SPILL_FEATURE_FLAG.isEnabled());
        if (indexExists(GROUPS_INDEX)) {
            // the suite's cluster keeps the indices across the tests
            ensureGreen(GROUPS_INDEX, KEYS_INDEX);
            return;
        }
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(GROUPS_INDEX)
                .setSettings(Settings.builder().put("index.number_of_shards", 2 * DATA_DRIVERS).put("index.number_of_replicas", 0))
                .setMapping("ts", "type=long", "host", "type=keyword")
        );
        int batch = 10_000;
        for (int from = 0; from < GROUPS; from += batch) {
            BulkRequestBuilder bulk = client().prepareBulk();
            for (int doc = from; doc < from + batch; doc++) {
                String host = String.format(Locale.ROOT, "host-%07d", doc);
                bulk.add(client().prepareIndex(GROUPS_INDEX).setSource("ts", (doc * 2654435761L) % 1_000_000_007L, "host", host));
            }
            assertFalse(bulk.get().hasFailures());
        }
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(KEYS_INDEX)
                .setSettings(Settings.builder().put("index.number_of_shards", DATA_DRIVERS).put("index.number_of_replicas", 0))
                .setMapping("key", "type=keyword")
        );
        String[] routings = new String[DATA_DRIVERS];
        for (int shard = 0; shard < DATA_DRIVERS; shard++) {
            routings[shard] = routingKeyForShard(KEYS_INDEX, shard);
        }
        batch = 1_000;
        for (int from = 0; from < KEYS; from += batch) {
            BulkRequestBuilder bulk = client().prepareBulk();
            for (int key = from; key < from + batch; key++) {
                String value = String.format(Locale.ROOT, "key-%05d-", key) + KEY_PADDING;
                for (String routing : routings) {
                    bulk.add(client().prepareIndex(KEYS_INDEX).setRouting(routing).setSource("key", value));
                }
            }
            assertFalse(bulk.get().hasFailures());
        }
        client().admin().indices().prepareRefresh(GROUPS_INDEX, KEYS_INDEX).get();
    }

    @After
    public void resetTheBreaker() {
        updateClusterSettings(Settings.builder().putNull(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey()));
    }

    /** Sets the request breaker's limit; a query's budget is half of it, the setting's default. */
    private static void requestBreakerLimit(String limit) {
        updateClusterSettings(Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), limit));
    }

    /**
     * The request this suite sends: a data driver a shard or two, the minimum and the budget as a node has them, and
     * a failure rather than a part of the result should the breaker trip.
     */
    private static EsqlQueryRequest request(String query, int pageSize) {
        Settings pragmas = Settings.builder()
            .put(QueryPragmas.TASK_CONCURRENCY.getKey(), DATA_DRIVERS)
            .put(QueryPragmas.DATA_PARTITIONING.getKey(), "shard")
            .put(QueryPragmas.PAGE_SIZE.getKey(), pageSize)
            .build();
        EsqlQueryRequest request = new EsqlQueryRequest();
        request.query(query);
        request.pragmas(new QueryPragmas(pragmas));
        request.acceptedPragmaRisks(true);
        request.profile(true);
        request.allowPartialResults(false);
        return request;
    }

    /**
     * Grouped Top-N emits at its finish, so the data drivers' operators hold all there is while they read: three of
     * them, on a breaker of 30 MB, hold 10 MB each when it is full.
     */
    public void testGroupedTopNOverManySmallOperatorsSpillsAndCompletes() {
        requestBreakerLimit("30mb");
        String query = "FROM " + GROUPS_INDEX + " | SORT ts DESC | LIMIT 1 BY host | STATS n = COUNT(*)";
        try (EsqlQueryResponse response = run(request(query, 1000), TimeValue.timeValueMinutes(5))) {
            assertFalse(response.isPartial());
            List<List<Object>> values = getValuesList(response);
            assertThat(values, hasSize(1));
            assertThat("every host has its row", values.get(0).get(0), equalTo((long) GROUPS));
            Function<OperatorStatus, Long> spilled = operator -> operator.status() instanceof GroupedTopNOperatorStatus status
                ? status.rowsSpilled()
                : null;
            assertThat("several data drivers held the groups", operators(response, "data", spilled), hasSize(greaterThan(1)));
            assertThat("the data drivers' operators spilled", sum(operators(response, "data", spilled)), greaterThan(0L));
            assertThat("the node's reduction spilled", sum(operators(response, "node_reduce", spilled)), greaterThan(0L));
        }
    }

    /**
     * LIMIT BY streams, so every stage holds the keys at once: five operators with 14 MB of keys each, which is more
     * than a breaker of 64 MB has room for and, for each of them, less than the default minimum.
     */
    public void testLimitByOverManySmallOperatorsSpillsAndCompletes() {
        requestBreakerLimit("64mb");
        String query = "FROM " + KEYS_INDEX + " | LIMIT 1 BY key | STATS n = COUNT(*)";
        // pages of wide keys that are small beside the breaker's limit
        try (EsqlQueryResponse response = run(request(query, 200), TimeValue.timeValueMinutes(5))) {
            assertFalse(response.isPartial());
            List<List<Object>> values = getValuesList(response);
            assertThat(values, hasSize(1));
            assertThat("every key has its row", values.get(0).get(0), equalTo((long) KEYS));
            Function<OperatorStatus, Long> spilled = operator -> operator.status() instanceof GroupedLimitOperator.Status status
                ? status.rowsSpilled()
                : null;
            assertThat("several data drivers held the keys", operators(response, "data", spilled), hasSize(greaterThan(1)));
            assertThat("the data drivers' operators spilled", sum(operators(response, "data", spilled)), greaterThan(0L));
        }
    }

    /** What {@code rowsSpilled} says of each operator of its kind in the drivers of {@code stage}. */
    private static List<Long> operators(EsqlQueryResponse response, String stage, Function<OperatorStatus, Long> rowsSpilled) {
        List<Long> spilled = new ArrayList<>();
        for (DriverProfile driver : response.profile().drivers()) {
            if (driver.description().equals(stage)) {
                for (OperatorStatus operator : driver.operators()) {
                    Long rows = rowsSpilled.apply(operator);
                    if (rows != null) {
                        spilled.add(rows);
                    }
                }
            }
        }
        return spilled;
    }

    private static long sum(List<Long> values) {
        return values.stream().mapToLong(Long::longValue).sum();
    }
}
