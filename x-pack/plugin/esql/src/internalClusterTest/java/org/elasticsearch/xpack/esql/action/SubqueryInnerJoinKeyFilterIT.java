/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.versionfield.VersionFieldPlugin;
import org.junit.After;
import org.junit.Before;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;

/**
 * An {@code INNER JOIN} on a subquery drops the left rows whose key isn't in the subquery's result. When the left side reads an index
 * and the subquery returns few keys, it pushes them to Lucene as a {@code terms} query, so only the left rows that can match are read.
 * <p>
 * Every query here reads {@code events}, whose {@code marker} runs from 0 to {@value #DOCS} - 1, and every subquery reads a few of its
 * rows by {@code marker}. The rows the Lucene sources emit tell a filtered left side from a full one: fewer than {@value #DOCS} in total
 * only when the left side was filtered.
 */
public class SubqueryInnerJoinKeyFilterIT extends AbstractEsqlIntegTestCase {

    private static final int DOCS = 1_000;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(VersionFieldPlugin.class);
        return plugins;
    }

    /**
     * Each {@code k_*} field holds a key of its type that is distinct for every document, except {@code k_boolean}, which is
     * {@code true} for every tenth. {@code k_mv} is missing from every 50th document, starting at marker 7, and holds two values in every
     * 40th, starting at marker 3.
     */
    @Before
    public void createEvents() {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("events")
                .setSettings(Settings.builder().put("index.number_of_shards", randomIntBetween(1, 3)).put("index.number_of_replicas", 0))
                .setMapping(
                    "marker",
                    "type=long",
                    "k_keyword",
                    "type=keyword",
                    "k_integer",
                    "type=integer",
                    "k_long",
                    "type=long",
                    "k_double",
                    "type=double",
                    "k_half_float",
                    "type=half_float",
                    "k_float",
                    "type=float",
                    "k_ip",
                    "type=ip",
                    "k_version",
                    "type=version",
                    "k_boolean",
                    "type=boolean",
                    "k_date",
                    "type=date",
                    "k_mv",
                    "type=keyword"
                )
        );
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < DOCS; i++) {
            Map<String, Object> source = new LinkedHashMap<>();
            source.put("marker", i);
            source.put("k_keyword", "k-" + i);
            source.put("k_integer", i * 3);
            source.put("k_long", 10_000_000_000L + i);
            source.put("k_double", i + 0.5);
            source.put("k_half_float", i);
            source.put("k_float", i + 0.5);
            source.put("k_ip", "10.0." + (i / 256) + "." + (i % 256));
            source.put("k_version", "1.0." + i);
            source.put("k_boolean", i % 10 == 0);
            source.put("k_date", Instant.parse("2026-01-01T00:00:00Z").plusSeconds(i).toString());
            if (i % 50 != 7) {
                source.put("k_mv", i % 40 == 3 ? List.of("m-" + i, "m-" + (i + 1)) : "m-" + i);
            }
            bulk.add(new IndexRequest("events").source(source));
        }
        BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        ensureYellow("events");
    }

    @After
    public void resetThreshold() {
        updateClusterSettings(Settings.builder().putNull(PlannerSettings.IN_SUBQUERY_HASH_JOIN_THRESHOLD.getKey()));
    }

    public void testKeywordKey() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_keyword) ON k_keyword
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 3L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    public void testIntegerKey() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_integer) ON k_integer
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 3L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    public void testLongKey() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_long) ON k_long
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 3L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    public void testDoubleKey() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_double) ON k_double
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 3L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    /**
     * A {@code half_float} field is read as {@code double}, and its shard rejects a {@code terms} query with a value it can't hold,
     * such as {@code 100000.0}. So the left side isn't filtered, and the key that fits still matches.
     */
    public void testHalfFloatKeyOutOfItsRangeReadsEveryRow() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (ROW k_half_float = [1.0, 100000.0] | MV_EXPAND k_half_float) ON k_half_float
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(1L, 1L))));
        assertThat(result.rowsRead(), greaterThanOrEqualTo((long) DOCS));
    }

    /**
     * A {@code float} field is read as {@code double}, and its shard rejects a {@code terms} query with a value it can't hold, such as
     * {@code 1.0E40}. So the left side isn't filtered, and the key that fits still matches.
     */
    public void testFloatKeyOutOfItsRangeReadsEveryRow() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (ROW k_float = [1.5, 1.0E40] | MV_EXPAND k_float) ON k_float
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(1L, 1L))));
        assertThat(result.rowsRead(), greaterThanOrEqualTo((long) DOCS));
    }

    public void testIpKey() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_ip) ON k_ip
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 3L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    public void testVersionKey() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_version) ON k_version
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 3L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    /**
     * The subquery returns only {@code true}, so the left side reads the hundred documents whose {@code k_boolean} is {@code true}.
     */
    public void testBooleanKey() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 1 | KEEP k_boolean) ON k_boolean
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(100L, 49_500L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    /**
     * A date key isn't pushed: the shard parses a pushed date with the field's own format, which the coordinator can't see
     * (https://github.com/elastic/elasticsearch/issues/166324).
     */
    public void testDateKeyReadsEveryRow() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_date) ON k_date
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 3L))));
        assertThat(result.rowsRead(), greaterThanOrEqualTo((long) DOCS));
    }

    /**
     * Each key of a join on two keys filters the left side on its own values.
     */
    public void testTwoKeys() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_keyword, k_integer) ON k_keyword, k_integer
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 3L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    /**
     * The subquery returns the {@code k_mv} of markers 0 to 9: a NULL for marker 7, and two values, {@code m-3} and {@code m-4}, for
     * marker 3. Neither matches, so the join matches markers 0, 1, 2, 4, 5, 6, 8 and 9. The left document of marker 3 holds the same
     * two values, and a multi-valued key matches nothing either. The filter keeps that document, as it has values among the keys, and
     * the join then drops it, so the rows are the same with the filter and without it.
     */
    public void testMultivaluedAndNullKeys() {
        QueryResult filtered = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 10 | KEEP k_mv) ON k_mv
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(filtered.rows(), equalTo(List.of(List.of(8L, 35L))));
        assertThat("only the left rows with a key among the subquery's were read", filtered.rowsRead(), lessThan((long) DOCS));

        updateClusterSettings(Settings.builder().put(PlannerSettings.IN_SUBQUERY_HASH_JOIN_THRESHOLD.getKey(), 0));
        QueryResult unfiltered = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 10 | KEEP k_mv) ON k_mv
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(unfiltered.rows(), equalTo(List.of(List.of(8L, 35L))));
        assertThat("a threshold of 0 turns the filter off", unfiltered.rowsRead(), greaterThanOrEqualTo((long) DOCS));
    }

    /**
     * A {@code LEFT OUTER JOIN} keeps every left row, so it reads them all.
     */
    public void testLeftOuterJoinReadsEveryRow() {
        QueryResult result = runProfiled("""
            FROM events
            | LEFT OUTER JOIN (FROM events | WHERE marker < 3 | KEEP k_keyword, k_integer | RENAME k_integer AS matched) ON k_keyword
            | STATS rows = COUNT(*), matches = COUNT(matched)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(1_000L, 3L))));
        assertThat(result.rowsRead(), greaterThanOrEqualTo((long) DOCS));
    }

    /**
     * The subquery returns 150 keys, more than the default threshold of 100, so the left side isn't filtered.
     */
    public void testMoreKeysThanTheThresholdReadEveryRow() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 150 | KEEP k_keyword) ON k_keyword
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(150L, 11_175L))));
        assertThat(result.rowsRead(), greaterThanOrEqualTo((long) DOCS));
    }

    /**
     * With a threshold of {@code -1} the limit is the most terms the index accepts, so 150 keys filter the left side.
     */
    public void testCostBasedThresholdFiltersOnMoreKeys() {
        updateClusterSettings(Settings.builder().put(PlannerSettings.IN_SUBQUERY_HASH_JOIN_THRESHOLD.getKey(), -1));
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 150 | KEEP k_keyword) ON k_keyword
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(150L, 11_175L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    /**
     * A threshold set above the index's {@code index.max_terms_count} is capped at it: 150 keys are more than the index accepts in a
     * {@code terms} query, so the left side isn't filtered rather than the query failing.
     */
    public void testThresholdAboveMaxTermsCountReadsEveryRow() {
        updateIndexSettings(Settings.builder().put(IndexSettings.MAX_TERMS_COUNT_SETTING.getKey(), 120), "events");
        updateClusterSettings(Settings.builder().put(PlannerSettings.IN_SUBQUERY_HASH_JOIN_THRESHOLD.getKey(), 500));
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 150 | KEEP k_keyword) ON k_keyword
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(150L, 11_175L))));
        assertThat(result.rowsRead(), greaterThanOrEqualTo((long) DOCS));
    }

    /**
     * The filter goes below a {@code DISSECT} of another field, down to the index.
     */
    public void testAfterDissect() {
        QueryResult result = runProfiled("""
            FROM events
            | DISSECT k_keyword "k-%{n}"
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_integer) ON k_integer
            | STATS matches = COUNT(*), total = SUM(TO_INTEGER(n))
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 3L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    /**
     * The filter goes below an {@code MV_EXPAND} of another field, down to the index. Marker 3 holds two values of {@code k_mv}, so
     * it gives two rows.
     */
    public void testAfterMvExpandOfOtherField() {
        QueryResult result = runProfiled("""
            FROM events
            | MV_EXPAND k_mv
            | INNER JOIN (FROM events | WHERE marker < 4 | KEEP k_integer) ON k_integer
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(5L, 9L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    /**
     * The filter goes below a {@code LOOKUP JOIN} on another field, down to the index.
     */
    public void testAfterLookupJoin() {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("marker_labels")
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.mode", "lookup"))
                .setMapping("marker", "type=long", "label", "type=keyword")
        );
        client().prepareBulk()
            .add(new IndexRequest("marker_labels").source("marker", 0, "label", "zero"))
            .add(new IndexRequest("marker_labels").source("marker", 1, "label", "one"))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        ensureYellow("marker_labels");

        QueryResult result = runProfiled("""
            FROM events
            | LOOKUP JOIN marker_labels ON marker
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_integer) ON k_integer
            | STATS matches = COUNT(*), labels = COUNT(label)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 2L))));
        assertThat("only the matching left rows were read", result.rowsRead(), lessThan((long) DOCS));
    }

    /**
     * The key of the second join is a column of the first join's subquery, so the second join's filter goes into that subquery.
     * That subquery runs first, before the second join's subquery has returned its keys, and drops the filter. The left side is still
     * filtered on the first join's keys, markers 0 to 4, and the second join keeps markers 0 to 2.
     */
    public void testKeyFromEarlierSubquery() {
        QueryResult result = runProfiled("""
            FROM events
            | INNER JOIN (FROM events | WHERE marker < 5 | KEEP k_keyword, k_integer) ON k_keyword
            | INNER JOIN (FROM events | WHERE marker < 3 | KEEP k_integer) ON k_integer
            | STATS matches = COUNT(*), total = SUM(marker)
            """);

        assertThat(result.rows(), equalTo(List.of(List.of(3L, 3L))));
        assertThat("only the left rows matching the first join's keys were read", result.rowsRead(), lessThan((long) DOCS));
    }

    /**
     * A {@code KNN} before the join gets none of the subquery's keys as a prefilter, which would change the documents it finds. Its
     * ten nearest documents are markers 0 to 9, and the subquery returns the keys of markers 15 to 19, so nothing matches. The query
     * goes through a node that holds no shard, so the plan it sends to the data node is serialized.
     */
    public void testAfterKnn() {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("vectors")
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
                .setMapping("""
                    {
                      "properties": {
                        "marker": { "type": "long" },
                        "k_keyword": { "type": "keyword" },
                        "vec": { "type": "dense_vector", "dims": 3, "similarity": "l2_norm" }
                      }
                    }
                    """)
        );
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < 20; i++) {
            bulk.add(new IndexRequest("vectors").source("marker", i, "k_keyword", "k-" + i, "vec", List.of(i, i, i)));
        }
        BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        ensureYellow("vectors");
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);

        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("""
            FROM vectors
            | WHERE KNN(vec, [0.0, 0.0, 0.0], {"k": 10})
            | INNER JOIN (FROM vectors | WHERE marker >= 15 | KEEP k_keyword) ON k_keyword
            | STATS matches = COUNT(*)
            """);
        request.pragmas(getPragmas());
        try (
            EsqlQueryResponse result = client(coordinator).execute(EsqlQueryAction.INSTANCE, request)
                .actionGet(TimeValue.timeValueSeconds(30))
        ) {
            assertThat(getValuesList(result), equalTo(List.of(List.of(0L))));
        }
    }

    /**
     * Runs a query with profiling, and sums the rows the Lucene sources emitted, the subquery's included.
     */
    private QueryResult runProfiled(String query) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        request.pragmas(getPragmas());
        try (EsqlQueryResponse response = run(request)) {
            long rowsRead = 0;
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    if (operator.status() instanceof LuceneSourceOperator.Status status) {
                        rowsRead += status.rowsEmitted();
                    }
                }
            }
            return new QueryResult(getValuesList(response), rowsRead);
        }
    }

    private record QueryResult(List<List<Object>> rows, long rowsRead) {}
}
