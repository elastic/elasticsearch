/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;

/**
 * Plans {@code STATS COUNT(*) BY keyword | SORT count DESC | LIMIT n} with the hash count top N, or not: the data node plan has a
 * {@code HashCountTopNOperator} only when the query asks for it, the query is that pattern and a single shard has every row.
 */
public class HashCountTopNIT extends AbstractEsqlIntegTestCase {
    private static final String TOP_N_QUERY = "FROM %s | STATS c = COUNT(*) BY kw | SORT c DESC | LIMIT %d";
    private static final int HOT_VALUES = 10;

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    public void testPragmaPlansTheOperator() {
        assumeTrue("requires query pragmas", canUseQueryPragmas());
        Map<String, Long> expected = createIndex("single", 1);
        int limit = between(1, 128);
        Run run = profiled(topN("single", limit), pragma());
        assertThat(run.operators, equalTo(run.driversOfTheDataNode));
        assertTrue("planned the operator", run.operators > 0);
        assertTopCounts(expected, run.rows, limit);
    }

    public void testNotPlannedByDefault() {
        createIndex("single", 1);
        Run run = profiled(topN("single", 10), null);
        assertThat(run.operators, equalTo(0));
    }

    public void testClusterSettingPlansTheOperator() {
        Map<String, Long> expected = createIndex("single", 1);
        updateEnabled(true);
        try {
            Run run = profiled(topN("single", 10), null);
            assertTrue("planned the operator", run.operators > 0);
            assertTopCounts(expected, run.rows, 10);
        } finally {
            updateEnabled(null);
        }
        assertThat(profiled(topN("single", 10), null).operators, equalTo(0));
    }

    public void testTwoShardsAreNotPlanned() {
        assumeTrue("requires query pragmas", canUseQueryPragmas());
        Map<String, Long> expected = createIndex("two", 2);
        Run run = profiled(topN("two", 10), pragma());
        assertThat(run.operators, equalTo(0));
        assertTopCounts(expected, run.rows, 10);
    }

    public void testOtherQueriesAreNotPlanned() {
        assumeTrue("requires query pragmas", canUseQueryPragmas());
        createIndex("single", 1);
        List<String> queries = List.of(
            "FROM single | STATS c = COUNT(*) BY kw | SORT c DESC | LIMIT 129",
            "FROM single | STATS c = COUNT(*) BY kw | SORT c ASC | LIMIT 10",
            "FROM single | STATS c = COUNT(*) BY kw | SORT c DESC",
            "FROM single | STATS c = COUNT(*) BY kw | SORT kw DESC | LIMIT 10",
            "FROM single | STATS c = COUNT(*), m = MAX(n) BY kw | SORT c DESC | LIMIT 10",
            "FROM single | STATS c = COUNT(n) BY kw | SORT c DESC | LIMIT 10",
            "FROM single | STATS c = COUNT(*) BY n | SORT c DESC | LIMIT 10"
        );
        for (String query : queries) {
            assertThat(query, profiled(query, pragma()).operators, equalTo(0));
        }
    }

    /**
     * Skewed keys: {@link #HOT_VALUES} hot values with counts that fall by rank, over many values that occur once.
     * Returns the count of every hot value.
     */
    private Map<String, Long> createIndex(String name, int shards) {
        assertAcked(
            prepareCreate(name).setSettings(Settings.builder().put("index.number_of_shards", shards).put("index.number_of_replicas", 0))
                .setMapping("kw", "type=keyword", "n", "type=long")
        );
        Map<String, Long> counts = new HashMap<>();
        int id = 0;
        for (int hot = 0; hot < HOT_VALUES; hot++) {
            String key = "hot-" + hot;
            int docs = 400 - 30 * hot;
            counts.put(key, (long) docs);
            for (int d = 0; d < docs; d++) {
                prepareIndex(name).setSource("kw", key, "n", id++).get();
            }
        }
        for (int d = 0; d < 1000; d++) {
            prepareIndex(name).setSource("kw", "unique-" + d, "n", id++).get();
        }
        indicesAdmin().prepareRefresh(name).get();
        return counts;
    }

    private static String topN(String index, int limit) {
        return String.format(Locale.ROOT, TOP_N_QUERY, index, limit);
    }

    private static QueryPragmas pragma() {
        return new QueryPragmas(Settings.builder().put(QueryPragmas.HASH_COUNT_PUSHDOWN.getKey(), true).build());
    }

    private void updateEnabled(Boolean enabled) {
        assertAcked(
            client().admin()
                .cluster()
                .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .setPersistentSettings(
                    enabled == null
                        ? Settings.builder().putNull(PlannerSettings.HASH_COUNT_TOP_N_ENABLED.getKey())
                        : Settings.builder().put(PlannerSettings.HASH_COUNT_TOP_N_ENABLED.getKey(), enabled)
                )
        );
    }

    /**
     * @param operators how many {@code HashCountTopNOperator}s the drivers of the query have
     * @param driversOfTheDataNode how many drivers read from the index
     */
    private record Run(List<List<Object>> rows, int operators, int driversOfTheDataNode) {}

    private Run profiled(String query, QueryPragmas pragmas) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        request.pragmas(pragmas == null ? QueryPragmas.EMPTY : pragmas);
        try (EsqlQueryResponse response = run(request)) {
            List<List<Object>> rows = new ArrayList<>();
            response.values().forEachRemaining(row -> {
                List<Object> values = new ArrayList<>();
                row.forEachRemaining(values::add);
                rows.add(values);
            });
            int operators = 0;
            int drivers = 0;
            for (DriverProfile driver : response.profile().drivers()) {
                boolean reads = false;
                boolean counts = false;
                for (OperatorStatus operator : driver.operators()) {
                    reads |= operator.operator().startsWith("LuceneSourceOperator");
                    counts |= operator.operator().startsWith("HashCountTopNOperator");
                }
                drivers += reads ? 1 : 0;
                operators += counts ? 1 : 0;
            }
            return new Run(rows, operators, drivers);
        }
    }

    private static void assertTopCounts(Map<String, Long> expected, List<List<Object>> rows, int limit) {
        assertThat(rows.size(), equalTo(limit));
        for (List<Object> row : rows) {
            long count = (Long) row.get(0);
            String key = (String) row.get(1);
            if (expected.containsKey(key)) {
                assertThat(key, count, equalTo(expected.get(key)));
            } else {
                assertThat("only a tie with the values that occur once", count, equalTo(1L));
            }
        }
        long[] top = expected.values().stream().sorted((a, b) -> Long.compare(b, a)).limit(limit).mapToLong(Long::longValue).toArray();
        for (int i = 0; i < Math.min(limit, HOT_VALUES); i++) {
            assertThat((Long) rows.get(i).get(0), equalTo(top[i]));
        }
    }
}
