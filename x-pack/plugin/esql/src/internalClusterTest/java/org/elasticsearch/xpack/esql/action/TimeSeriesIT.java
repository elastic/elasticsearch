/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.TsidBuilder;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.Rounding;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.iterable.Iterables;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperatorStatus;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.LimitOperator;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.compute.operator.TimeSeriesAggregationOperator;
import org.elasticsearch.compute.operator.TsInfoOperator;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.hamcrest.Matchers;
import org.junit.Before;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.index.mapper.DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

@LuceneTestCase.SuppressCodecs("*") // require production codecs
public class TimeSeriesIT extends AbstractEsqlIntegTestCase {
    private static final String PROMQL_QUERY_TIME = "2024-05-10T00:01:00Z";

    public void testEmpty() {
        Settings settings = Settings.builder().put("mode", "time_series").putList("routing_path", List.of("host")).build();
        client().admin()
            .indices()
            .prepareCreate("empty_index")
            .setSettings(settings)
            .setMapping(
                "@timestamp",
                "type=date",
                "project",
                "type=keyword",
                "host",
                "type=keyword,time_series_dimension=true",
                "cpu",
                "type=long,time_series_metric=gauge"
            )
            .get();
        run("TS empty_index | LIMIT 1").close();
    }

    record Doc(
        Collection<String> project,
        String host,
        String cluster,
        long timestamp,
        int requestCount,
        double cpu,
        ByteSizeValue memory
    ) {}

    final List<Doc> docs = new ArrayList<>();

    record RequestCounter(long timestamp, long count) {

    }

    static Double computeRate(List<RequestCounter> values) {
        List<RequestCounter> sorted = values.stream().sorted(Comparator.comparingLong(RequestCounter::timestamp)).toList();
        if (sorted.size() < 2) {
            return null;
        }
        long resets = 0;
        for (int i = 0; i < sorted.size() - 1; i++) {
            if (sorted.get(i).count > sorted.get(i + 1).count) {
                resets += sorted.get(i).count;
            }
        }
        RequestCounter last = sorted.get(sorted.size() - 1);
        RequestCounter first = sorted.get(0);
        double dv = resets + last.count - first.count;
        double dt = last.timestamp - first.timestamp;
        return dv * 1000 / dt;
    }

    @Before
    public void populateIndex() {
        Settings.Builder settings = Settings.builder().put("mode", "time_series").putList("routing_path", List.of("host", "cluster"));
        if (randomBoolean()) {
            settings.put("index.number_of_replicas", 0).put(IndexSettings.SYNTHETIC_ID.getKey(), true);
        }
        client().admin()
            .indices()
            .prepareCreate("hosts")
            .setSettings(settings)
            .setMapping(
                "@timestamp",
                "type=date",
                "project",
                "type=keyword",
                "host",
                "type=keyword,time_series_dimension=true",
                "cluster",
                "type=keyword,time_series_dimension=true",
                "cpu",
                "type=double,time_series_metric=gauge",
                "memory",
                "type=long,time_series_metric=gauge",
                "request_count",
                "type=integer,time_series_metric=counter"
            )
            .get();
        Map<String, String> hostToClusters = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            hostToClusters.put("p" + i, randomFrom("qa", "prod"));
        }
        long timestamp = DEFAULT_DATE_TIME_FORMATTER.parseMillis("2024-04-15T00:00:00Z");
        int numDocs = between(50, 200);
        docs.clear();
        Map<String, Integer> requestCounts = new HashMap<>();
        List<String> allProjects = List.of("project-1", "project-2", "project-3");
        for (int i = 0; i < numDocs; i++) {
            List<String> hosts = randomSubsetOf(between(1, hostToClusters.size()), hostToClusters.keySet());
            timestamp += between(1, 10) * 1000L;
            for (String host : hosts) {
                var requestCount = requestCounts.compute(host, (k, curr) -> {
                    if (curr == null || randomInt(100) <= 20) {
                        return randomIntBetween(0, 10);
                    } else {
                        return curr + randomIntBetween(1, 10);
                    }
                });
                int cpu = randomIntBetween(0, 100);
                ByteSizeValue memory = ByteSizeValue.ofBytes(randomIntBetween(1024, 1024 * 1024));
                List<String> projects = randomSubsetOf(between(1, 3), allProjects);
                docs.add(new Doc(projects, host, hostToClusters.get(host), timestamp, requestCount, cpu, memory));
            }
        }
        Randomness.shuffle(docs);
        for (Doc doc : docs) {
            client().prepareIndex("hosts")
                .setSource(
                    "@timestamp",
                    doc.timestamp,
                    "project",
                    doc.project,
                    "host",
                    doc.host,
                    "cluster",
                    doc.cluster,
                    "cpu",
                    doc.cpu,
                    "memory",
                    doc.memory.getBytes(),
                    "request_count",
                    doc.requestCount
                )
                .get();
        }
        client().admin().indices().prepareRefresh("hosts").get();
    }

    /**
     * End-to-end check that final-result chunking is transparent: driving the coordinator's final aggregation with a tiny
     * {@code esql.time_series.target_chunk_rows} (so the final output is split into many pages) must produce the same
     * result set as the default (single-page) run. The queries route the chunked final output through downstream
     * operators — {@code SORT} (TopN) and a following {@code STATS ... BY <dimension>} — so this also covers downstream
     * multi-page consumption. Rows are matched by their non-floating-point cells because chunking only changes pagination,
     * not the rows produced (row ordering for tied sort keys is not guaranteed to match across two independent runs).
     * Floating-point values are compared with a tolerance: chunking changes the order in which partial sums are combined
     * (e.g. {@code sum(rate(...))}), so results may differ in the last ULP, which is expected and not a correctness issue.
     * Rounding both sides to a fixed number of decimals would not absorb this, because a value next to a rounding midpoint
     * can round in different directions after a one-ULP change.
     */
    public void testFinalChunkingMatchesUnchunked() {
        assumeTrue("query pragmas require a snapshot build", canUseQueryPragmas());
        client().admin().indices().prepareRefresh("hosts").get();
        List<String> queries = List.of(
            "TS hosts | STATS load=avg(cpu) BY cluster, bucket(@timestamp, 1 minute) | SORT cluster, load",
            "TS hosts | STATS r=sum(rate(request_count)) BY cluster, bucket(@timestamp, 1 minute) | SORT cluster, r",
            "TS hosts | STATS load=avg(cpu) BY host, tbucket=bucket(@timestamp, 1 minute) | STATS peak=max(load) BY host | SORT host"
        );
        for (String query : queries) {
            List<List<Object>> unchunked = sortByNonDoubleCells(runWithChunkRows(query, 100_000));
            List<List<Object>> chunked = sortByNonDoubleCells(runWithChunkRows(query, 1));
            String message = "chunked final output must match unchunked for [" + query + "]";
            assertThat(message, chunked, hasSize(unchunked.size()));
            for (int r = 0; r < unchunked.size(); r++) {
                List<Object> expectedRow = unchunked.get(r);
                List<Object> actualRow = chunked.get(r);
                String rowMessage = message + ", expected row " + expectedRow + " but was " + actualRow;
                assertThat(rowMessage, actualRow, hasSize(expectedRow.size()));
                for (int c = 0; c < expectedRow.size(); c++) {
                    if (expectedRow.get(c) instanceof Double expected && actualRow.get(c) instanceof Double actual) {
                        assertThat(rowMessage, actual, closeTo(expected, 1e-9 * Math.max(1, Math.abs(expected))));
                    } else {
                        assertThat(rowMessage, actualRow.get(c), equalTo(expectedRow.get(c)));
                    }
                }
            }
        }
    }

    private List<List<Object>> runWithChunkRows(String query, int targetChunkRows) {
        EsqlQueryRequest request = new EsqlQueryRequest();
        request.query(query);
        request.acceptedPragmaRisks(true);
        request.pragmas(
            new QueryPragmas(Settings.builder().put(PlannerSettings.TIME_SERIES_TARGET_CHUNK_ROWS.getKey(), targetChunkRows).build())
        );
        try (EsqlQueryResponse resp = run(request)) {
            return EsqlTestUtils.getValuesList(resp);
        }
    }

    /**
     * Sorts rows by their non-floating-point cells, so two runs line up row by row independent of tied-sort-key ordering.
     * The grouping keys in {@link #testFinalChunkingMatchesUnchunked} are unique per row, so this order is total.
     */
    private static List<List<Object>> sortByNonDoubleCells(List<List<Object>> rows) {
        return rows.stream()
            .sorted(Comparator.comparing(row -> row.stream().filter(v -> v instanceof Double == false).toList().toString()))
            .toList();
    }

    public void testWithoutStats() {
        try (EsqlQueryResponse resp = run("TS hosts | SORT @timestamp DESC, host | KEEP @timestamp, host, cpu | LIMIT 5")) {
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            List<Doc> topDocs = docs.stream()
                .sorted(Comparator.comparingLong(Doc::timestamp).reversed().thenComparing(Doc::host))
                .limit(5)
                .toList();
            assertThat(rows, hasSize(topDocs.size()));
            for (int i = 0; i < rows.size(); i++) {
                List<Object> r = rows.get(i);
                long timestamp = DEFAULT_DATE_TIME_FORMATTER.parseMillis((String) r.get(0));
                String pod = (String) r.get(1);
                double cpu = (Double) r.get(2);
                assertThat(topDocs.get(i).timestamp, equalTo(timestamp));
                assertThat(topDocs.get(i).host, equalTo(pod));
                assertThat(topDocs.get(i).cpu, equalTo(cpu));
            }
        }
    }

    public void testImplicitAggregate() {
        List<String> sortedGroups = docs.stream().map(d -> d.host).distinct().sorted().toList();
        client().admin().indices().prepareRefresh("hosts").get();
        try (EsqlQueryResponse resp = run("TS hosts | STATS load=avg(cpu) BY host | SORT host")) {
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            assertThat(rows, hasSize(sortedGroups.size()));
            for (int i = 0; i < rows.size(); i++) {
                List<Object> r = rows.get(i);
                String pod = (String) r.get(1);
                assertThat(pod, equalTo(sortedGroups.get(i)));
                Map<String, Doc> selected = new HashMap<>();
                for (Doc doc : docs) {
                    if (doc.host.equals(pod) == false) {
                        continue;
                    }
                    selected.compute(doc.cluster, (k, v) -> v == null || doc.timestamp > v.timestamp ? doc : v);
                }
                double sum = selected.values().stream().mapToDouble(d -> d.cpu).sum();
                double avg = sum / selected.size();
                assertThat((double) r.get(0), equalTo(avg));
            }
            try (EsqlQueryResponse resp2 = run("TS hosts | STATS load=avg(last_over_time(cpu)) BY host | SORT host")) {
                List<List<Object>> rows2 = EsqlTestUtils.getValuesList(resp2);
                assertThat(rows2, equalTo(rows));
            }
        }
    }

    public void testRateWithoutGrouping() {
        record RateKey(String cluster, String host) {

        }
        Map<RateKey, List<RequestCounter>> groups = new HashMap<>();
        for (Doc doc : docs) {
            RateKey key = new RateKey(doc.cluster, doc.host);
            groups.computeIfAbsent(key, k -> new ArrayList<>()).add(new RequestCounter(doc.timestamp, doc.requestCount));
        }
        List<Double> rates = new ArrayList<>();
        for (List<RequestCounter> group : groups.values()) {
            Double v = computeRate(group);
            if (v != null) {
                rates.add(v);
            }
        }
        try (var resp = run("TS hosts | STATS sum(rate(request_count))")) {
            assertThat(resp.columns(), equalTo(List.of(new ColumnInfoImpl("sum(rate(request_count))", "double", null))));
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(1));
            assertThat(values.get(0), hasSize(1));
            assertThat((double) values.get(0).get(0), closeTo(rates.stream().mapToDouble(d -> d).sum(), 0.1));
        }
        try (var resp = run("TS hosts | STATS max(rate(request_count)), min(rate(request_count))")) {
            assertThat(
                resp.columns(),
                equalTo(
                    List.of(
                        new ColumnInfoImpl("max(rate(request_count))", "double", null),
                        new ColumnInfoImpl("min(rate(request_count))", "double", null)
                    )
                )
            );
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(1));
            assertThat(values.get(0), hasSize(2));
            assertThat((double) values.get(0).get(0), closeTo(rates.stream().mapToDouble(d -> d).max().orElse(0.0), 0.1));
            assertThat((double) values.get(0).get(1), closeTo(rates.stream().mapToDouble(d -> d).min().orElse(0.0), 0.1));
        }
        try (var resp = run("TS hosts | STATS max(rate(request_count)), avg(rate(request_count))")) {
            assertThat(
                resp.columns(),
                equalTo(
                    List.of(
                        new ColumnInfoImpl("max(rate(request_count))", "double", null),
                        new ColumnInfoImpl("avg(rate(request_count))", "double", null)
                    )
                )
            );
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(1));
            assertThat(values.get(0), hasSize(2));
            assertThat((double) values.get(0).get(0), closeTo(rates.stream().mapToDouble(d -> d).max().orElse(0.0), 0.1));
            final double avg = rates.isEmpty() ? 0.0 : rates.stream().mapToDouble(d -> d).sum() / rates.size();
            assertThat((double) values.get(0).get(1), closeTo(avg, 0.1));
        }
        try (var resp = run("TS hosts | STATS max(rate(request_count)), min(rate(request_count))")) {
            assertThat(
                resp.columns(),
                equalTo(
                    List.of(
                        new ColumnInfoImpl("max(rate(request_count))", "double", null),
                        new ColumnInfoImpl("min(rate(request_count))", "double", null)
                    )
                )
            );
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(1));
            assertThat(values.get(0), hasSize(2));
            assertThat((double) values.get(0).get(0), closeTo(rates.stream().mapToDouble(d -> d).max().orElse(0.0), 0.1));
            assertThat((double) values.get(0).get(1), closeTo(rates.stream().mapToDouble(d -> d).min().orElse(0.0), 0.1));
        }
    }

    public void testRateGroupedByCluster() {
        record RateKey(String cluster, String host) {

        }
        Map<RateKey, List<RequestCounter>> groups = new HashMap<>();
        for (Doc doc : docs) {
            RateKey key = new RateKey(doc.cluster, doc.host);
            groups.computeIfAbsent(key, k -> new ArrayList<>()).add(new RequestCounter(doc.timestamp, doc.requestCount));
        }
        Map<String, List<Double>> bucketToRates = new HashMap<>();
        for (Map.Entry<RateKey, List<RequestCounter>> e : groups.entrySet()) {
            List<Double> values = bucketToRates.computeIfAbsent(e.getKey().cluster, k -> new ArrayList<>());
            Double rate = computeRate(e.getValue());
            values.add(Objects.requireNonNullElse(rate, 0.0));
        }
        List<String> sortedKeys = bucketToRates.keySet().stream().sorted().toList();
        try (var resp = run("TS hosts | STATS sum(rate(request_count)) BY cluster | SORT cluster")) {
            assertThat(
                resp.columns(),
                equalTo(
                    List.of(new ColumnInfoImpl("sum(rate(request_count))", "double", null), new ColumnInfoImpl("cluster", "keyword", null))
                )
            );
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(bucketToRates.size()));
            for (int i = 0; i < bucketToRates.size(); i++) {
                List<Object> row = values.get(i);
                assertThat(row, hasSize(2));
                String key = sortedKeys.get(i);
                assertThat(row.get(1), equalTo(key));
                assertThat((double) row.get(0), closeTo(bucketToRates.get(key).stream().mapToDouble(d -> d).sum(), 0.1));
            }
        }
        try (var resp = run("TS hosts | STATS avg(rate(request_count)) BY cluster | SORT cluster")) {
            assertThat(
                resp.columns(),
                equalTo(
                    List.of(new ColumnInfoImpl("avg(rate(request_count))", "double", null), new ColumnInfoImpl("cluster", "keyword", null))
                )
            );
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(bucketToRates.size()));
            for (int i = 0; i < bucketToRates.size(); i++) {
                List<Object> row = values.get(i);
                assertThat(row, hasSize(2));
                String key = sortedKeys.get(i);
                assertThat(row.get(1), equalTo(key));
                List<Double> rates = bucketToRates.get(key);
                if (rates.isEmpty()) {
                    assertThat(row.get(0), equalTo(0.0));
                } else {
                    double avg = rates.stream().mapToDouble(d -> d).sum() / rates.size();
                    assertThat((double) row.get(0), closeTo(avg, 0.1));
                }
            }
        }
    }

    public void testApplyRateBeforeFinalGrouping() {
        record RateKey(String cluster, String host) {

        }
        Map<RateKey, List<RequestCounter>> groups = new HashMap<>();
        for (Doc doc : docs) {
            RateKey key = new RateKey(doc.cluster, doc.host);
            groups.computeIfAbsent(key, k -> new ArrayList<>()).add(new RequestCounter(doc.timestamp, doc.requestCount));
        }
        List<Double> rates = new ArrayList<>();
        for (List<RequestCounter> group : groups.values()) {
            Double v = computeRate(group);
            if (v != null) {
                rates.add(v);
            }
        }
        try (var resp = run("TS hosts | STATS sum(abs(rate(request_count)))")) {
            assertThat(resp.columns(), equalTo(List.of(new ColumnInfoImpl("sum(abs(rate(request_count)))", "double", null))));
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(1));
            assertThat(values.get(0), hasSize(1));
            assertThat((double) values.get(0).get(0), closeTo(rates.stream().mapToDouble(d -> d).sum(), 0.1));
        }
        try (var resp = run("TS hosts | STATS sum(10.0 * rate(request_count))")) {
            assertThat(resp.columns(), equalTo(List.of(new ColumnInfoImpl("sum(10.0 * rate(request_count))", "double", null))));
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(1));
            assertThat(values.get(0), hasSize(1));
            assertThat((double) values.get(0).get(0), closeTo(rates.stream().mapToDouble(d -> d * 10.0).sum(), 0.1));
        }
        try (var resp = run("TS hosts | STATS sum(20 * rate(request_count) + 10 * floor(rate(request_count)))")) {
            assertThat(
                resp.columns(),
                equalTo(List.of(new ColumnInfoImpl("sum(20 * rate(request_count) + 10 * floor(rate(request_count)))", "double", null)))
            );
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(1));
            assertThat(values.get(0), hasSize(1));
            assertThat((double) values.get(0).get(0), closeTo(rates.stream().mapToDouble(d -> 20. * d + 10.0 * Math.floor(d)).sum(), 0.1));
        }
    }

    public void testIndexMode() {
        createIndex("hosts-old");
        int numDocs = between(1, 10);
        for (int i = 0; i < numDocs; i++) {
            index("hosts-old", Integer.toString(i), Map.of("v", i));
        }
        refresh("hosts-old");
        List<ColumnInfoImpl> columns = List.of(
            new ColumnInfoImpl("_index", DataType.KEYWORD, null),
            new ColumnInfoImpl("_index_mode", DataType.KEYWORD, null)
        );
        for (String q : List.of("""
            FROM hosts* METADATA _index_mode, _index
            | WHERE _index_mode == "time_series"
            | STATS BY _index, _index_mode
            """, "TS hosts* METADATA _index_mode, _index | STATS BY _index, _index_mode")) {
            try (EsqlQueryResponse resp = run(q)) {
                assertThat(resp.columns(), equalTo(columns));
                List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
                assertThat(values, hasSize(1));
                assertThat(values, equalTo(List.of(List.of("hosts", "time_series"))));
            }
        }
        try (EsqlQueryResponse resp = run("""
            FROM hosts* METADATA _index_mode, _index
            | WHERE _index_mode == "standard"
            | STATS BY _index, _index_mode
            """)) {
            assertThat(resp.columns(), equalTo(columns));
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(1));
            assertThat(values, equalTo(List.of(List.of("hosts-old", "standard"))));
        }
        try (EsqlQueryResponse resp = run("""
            FROM hosts* METADATA _index_mode, _index
            | STATS BY _index, _index_mode
            | SORT _index
            """)) {
            assertThat(resp.columns(), equalTo(columns));
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(2));
            assertThat(values, equalTo(List.of(List.of("hosts", "time_series"), List.of("hosts-old", "standard"))));
        }

        Exception failure = expectThrows(Exception.class, () -> {
            EsqlQueryRequest request = new EsqlQueryRequest();
            request.query("""
                TS hosts-old METADATA _index_mode, _index
                | STATS BY _index, _index_mode
                | SORT _index
                """);
            request.allowPartialResults(false);
            run(request).close();
        });
        assertThat(failure.getMessage(), containsString("[hosts-old] is not a time series index. Use FROM command instead"));
    }

    public void testTsAgainstNonExistentIndex() {
        Exception failure = expectThrows(Exception.class, () -> {
            EsqlQueryRequest request = new EsqlQueryRequest();
            request.query("TS does_not_exist | STATS count(host) BY host");
            request.allowPartialResults(false);
            run(request).close();
        });
        assertThat(failure.getMessage(), containsString("Unknown index [does_not_exist]"));
    }

    public void testTsAgainstWildcardMatchingOnlyNonTsdsIndices() {
        // TS with a wildcard pattern that matches only non-TSDS indices should not produce "Unknown index"
        // but should resolve to an empty mapping (no TSDS indices matched the pattern).
        // The existing testIndexMode already covers "TS hosts*" which matches both TSDS and non-TSDS.
        // Here we verify only non-TSDS indices are present.
        createIndex("logs-test");
        try (var resp = run("TS logs-test* | LIMIT 0")) {
            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, empty());
        }
    }

    public void testTsStatsLastWithTimestampSort() {
        // TS two-phase semantics: first phase computes LastOverTime(cpu) and MAX(@timestamp) per _tsid,
        // second phase picks LAST(cpu_result, max_ts) per host (the result from the time series with the latest timestamp).
        record TsKey(String host, String cluster) {}
        Map<TsKey, Doc> lastPerTs = new HashMap<>();
        for (Doc doc : docs) {
            lastPerTs.merge(new TsKey(doc.host, doc.cluster), doc, (a, b) -> a.timestamp > b.timestamp ? a : b);
        }
        Map<String, Doc> lastByHost = new HashMap<>();
        for (var entry : lastPerTs.entrySet()) {
            lastByHost.merge(entry.getKey().host, entry.getValue(), (a, b) -> a.timestamp > b.timestamp ? a : b);
        }
        try (var resp = run("TS hosts | STATS last_cpu = LAST(cpu, @timestamp) BY host | SORT host")) {
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            List<String> sortedHosts = lastByHost.keySet().stream().sorted().toList();
            assertThat(rows, hasSize(sortedHosts.size()));
            for (int i = 0; i < rows.size(); i++) {
                String host = sortedHosts.get(i);
                assertThat(rows.get(i).get(1), equalTo(host));
                assertThat((double) rows.get(i).get(0), equalTo(lastByHost.get(host).cpu));
            }
        }
    }

    public void testTsStatsFirstWithTimestampSort() {
        // TS two-phase semantics for FIRST: first phase computes FirstOverTime(cpu) and MIN(@timestamp) per _tsid,
        // second phase picks FIRST(cpu_result, min_ts) per host (the result from the time series with the earliest timestamp).
        record TsKey(String host, String cluster) {}
        // First phase: FirstOverTime picks the value at the EARLIEST timestamp per time series
        Map<TsKey, Doc> firstPerTs = new HashMap<>();
        for (Doc doc : docs) {
            firstPerTs.merge(new TsKey(doc.host, doc.cluster), doc, (a, b) -> a.timestamp < b.timestamp ? a : b);
        }
        // Second phase: FIRST picks the result from the time series with the earliest MIN(@timestamp)
        Map<String, Doc> firstByHost = new HashMap<>();
        for (var entry : firstPerTs.entrySet()) {
            String host = entry.getKey().host;
            firstByHost.merge(host, entry.getValue(), (a, b) -> a.timestamp < b.timestamp ? a : b);
        }
        try (var resp = run("TS hosts | STATS first_cpu = FIRST(cpu, @timestamp) BY host | SORT host")) {
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            List<String> sortedHosts = firstByHost.keySet().stream().sorted().toList();
            assertThat(rows, hasSize(sortedHosts.size()));
            for (int i = 0; i < rows.size(); i++) {
                String host = sortedHosts.get(i);
                assertThat(rows.get(i).get(1), equalTo(host));
                assertThat((double) rows.get(i).get(0), equalTo(firstByHost.get(host).cpu));
            }
        }
    }

    public void testFieldDoesNotExist() {
        // the old-hosts index doesn't have the cpu field
        Settings settings = Settings.builder().put("mode", "time_series").putList("routing_path", List.of("host", "cluster")).build();
        client().admin()
            .indices()
            .prepareCreate("old-hosts")
            .setSettings(settings)
            .setMapping(
                "@timestamp",
                "type=date",
                "host",
                "type=keyword,time_series_dimension=true",
                "cluster",
                "type=keyword,time_series_dimension=true",
                "memory",
                "type=long,time_series_metric=gauge",
                "request_count",
                "type=integer,time_series_metric=counter"
            )
            .get();
        Randomness.shuffle(docs);
        for (Doc doc : docs) {
            client().prepareIndex("old-hosts")
                .setSource(
                    "@timestamp",
                    doc.timestamp,
                    "host",
                    doc.host,
                    "cluster",
                    doc.cluster,
                    "memory",
                    doc.memory.getBytes(),
                    "request_count",
                    doc.requestCount
                )
                .get();
        }
        client().admin().indices().prepareRefresh("old-hosts").get();
        try (var resp1 = run("""
            TS hosts,old-hosts
            | STATS sum(rate(request_count)), max(last_over_time(cpu)), max(last_over_time(memory)) BY cluster, host
            | SORT cluster, host
            | DROP `sum(rate(request_count))`
            """)) {
            try (var resp2 = run("""
                TS hosts
                | STATS sum(rate(request_count)), max(last_over_time(cpu)), max(last_over_time(memory)) BY cluster, host
                | SORT cluster, host
                | DROP `sum(rate(request_count))`
                """)) {
                List<List<Object>> values1 = EsqlTestUtils.getValuesList(resp1);
                List<List<Object>> values2 = EsqlTestUtils.getValuesList(resp2);
                assertThat(values1, equalTo(values2));
            }
        }
    }

    public void testProfile() {
        String dataNode = Iterables.get(clusterService().state().getNodes().getDataNodes().keySet(), 0);
        Settings indexSettings = Settings.builder()
            .put("mode", "time_series")
            .putList("routing_path", List.of("host", "cluster"))
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, between(1, 3))
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put("index.routing.allocation.require._id", dataNode)
            .put("index.codec", "default")
            .build();
        String index = "my-hosts";
        client().admin()
            .indices()
            .prepareCreate(index)
            .setSettings(indexSettings)
            .setMapping(
                "@timestamp",
                "type=date",
                "host",
                "type=keyword,time_series_dimension=true",
                "cluster",
                "type=keyword,time_series_dimension=true",
                "memory",
                "type=long,time_series_metric=gauge",
                "request_count",
                "type=integer,time_series_metric=counter"
            )
            .get();
        Randomness.shuffle(docs);
        for (Doc doc : docs) {
            client().prepareIndex(index)
                .setSource(
                    "@timestamp",
                    doc.timestamp,
                    "host",
                    doc.host,
                    "cluster",
                    doc.cluster,
                    "memory",
                    doc.memory.getBytes(),
                    "cpu",
                    doc.cpu,
                    "request_count",
                    doc.requestCount
                )
                .get();
        }
        client().admin().indices().prepareRefresh(index).get();
        QueryPragmas pragmas = new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.MAX_CONCURRENT_SHARDS_PER_NODE.getKey(), between(3, 10))
                .put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1)
                .put(QueryPragmas.DATA_PARTITIONING.getKey(), DataPartitioning.AUTO)
                .put(QueryPragmas.TIME_SERIES_SINGLE_PASS.getKey(), true)
                .put(PlannerSettings.DOC_THRESHOLD_AUTO_PARTITIONING.getKey(), 1)
                .build()
        );
        // rate with time-series partitioning
        {
            EsqlQueryRequest request = new EsqlQueryRequest();
            request.profile(true);
            request.pragmas(pragmas);
            request.acceptedPragmaRisks(true);
            request.query("TS my-hosts | STATS sum(rate(request_count)) BY cluster | SORT cluster");
            try (var resp = run(request)) {
                EsqlQueryResponse.Profile profile = resp.profile();
                List<DriverProfile> dataProfiles = profile.drivers()
                    .stream()
                    .filter(d -> d.description().equals(ComputeService.DATA_DESCRIPTION))
                    .toList();
                for (DriverProfile p : dataProfiles) {
                    assertThat(p.operators(), hasSize(9));
                    assertThat(p.operators().get(0).operator(), startsWith("TimeSeriesSourceOperator"));
                    assertThat(
                        p.operators().get(1).operator(),
                        equalTo("ValuesSourceReaderOperator[fields = [_tsid, request_count, @timestamp, <temporality>]]")
                    );
                    assertThat(p.operators().get(2).operator(), startsWith("TimeSeriesAggregationOperator"));
                    assertThat(p.operators().get(2).operator(), endsWith("mode=SINGLE]]]"));
                    assertThat(p.operators().get(3).operator(), startsWith("ProjectOperator"));
                    assertThat(p.operators().get(4).operator(), startsWith("ReadDimsOperator"));
                    assertThat(
                        p.operators().get(4).operator(),
                        endsWith("valuesSourceReader=ValuesSourceReaderOperator[fields = [cluster]]]")
                    );
                    assertThat(p.operators().get(5).operator(), startsWith("PackDimsOperator"));
                    assertThat(p.operators().get(6).operator(), startsWith("ProjectOperator"));
                    assertThat(p.operators().get(7).operator(), startsWith("HashAggregationOperator"));
                    assertThat(p.operators().get(7).operator(), containsString("HashAggregationOperator"));
                    assertThat(p.operators().get(7).operator(), endsWith("mode=INITIAL]]]"));
                    assertThat(p.operators().get(8).operator(), startsWith("ExchangeSinkOperator"));
                    LuceneSourceOperator.Status luceneStatus = (LuceneSourceOperator.Status) p.operators().get(0).status();
                    for (LuceneSliceQueue.PartitioningStrategy v : luceneStatus.partitioningStrategies().values()) {
                        if (TsidBuilder.useSingleBytePrefixLayout(IndexVersion.current())) {
                            assertThat(v, equalTo(LuceneSliceQueue.PartitioningStrategy.TIME_SERIES));
                        } else {
                            assertThat(v, equalTo(LuceneSliceQueue.PartitioningStrategy.SHARD));
                        }
                    }
                }
            }
        }
        {
            EsqlQueryRequest request = new EsqlQueryRequest();
            request.profile(true);
            request.pragmas(pragmas);
            request.acceptedPragmaRisks(true);
            request.query("TS my-hosts | STATS avg(avg_over_time(cpu)) BY cluster, bucket(@timestamp, 1minute) | SORT cluster");
            try (var resp = run(request)) {
                EsqlQueryResponse.Profile profile = resp.profile();
                List<DriverProfile> reduceProfiles = profile.drivers()
                    .stream()
                    .filter(d -> d.description().equals(ComputeService.REDUCE_DESCRIPTION))
                    .toList();
                assertThat(reduceProfiles, empty());
                List<DriverProfile> dataProfiles = profile.drivers().stream().filter(d -> d.description().equals("data")).toList();
                assertThat(dataProfiles, hasSize(1));
                List<OperatorStatus> ops = dataProfiles.get(0).operators();
                assertThat(ops, hasSize(9));
                assertThat(ops.get(0).operator(), containsString("LuceneSourceOperator"));
                assertThat(ops.get(0).status(), Matchers.instanceOf(LuceneSourceOperator.Status.class));
                LuceneSourceOperator.Status status = (LuceneSourceOperator.Status) ops.get(0).status();
                assertThat(status.processedShards().size(), Matchers.lessThanOrEqualTo(3));
                // read _timestamp
                assertThat(ops.get(1).operator(), containsString("ValuesSourceReaderOperator"));
                // round _timestamp
                assertThat(ops.get(2).operator(), containsString("EvalOperator"));
                // read _tisd, cpu
                assertThat(ops.get(3).operator(), containsString("ValuesSourceReaderOperator"));
                var readMetrics = (ValuesSourceReaderOperatorStatus) ops.get(3).status();
                assertThat(
                    readMetrics.readersBuilt().keySet(),
                    equalTo(
                        Set.of("_tsid:column_at_a_time:BytesRefsFromOrds.Singleton", "cpu:column_at_a_time:DoublesFromDocValues.Singleton")
                    )
                );
                assertThat(ops.get(4).operator(), containsString("TimeSeriesAggregationOperator"));
                assertThat(ops.get(5).operator(), containsString("ValuesSourceReaderOperator"));
                var readDimensions = (ValuesSourceReaderOperatorStatus) ops.get(5).status();
                assertThat(readDimensions.readersBuilt(), aMapWithSize(1));
                assertThat(
                    Iterables.get(readDimensions.readersBuilt().keySet(), 0),
                    either(equalTo("cluster:row_stride:BytesRefsFromOrds.Singleton")).or(
                        equalTo("cluster:column_at_a_time:BytesRefsFromOrds.Singleton")
                    )
                );
                assertThat(ops.get(7).operator(), containsString("ProjectOperator"));
                assertThat(ops.get(8).operator(), containsString("ExchangeSinkOperator"));
            }
        }
    }

    public void testAvgOrSumOverTimeProfile() {
        EsqlQueryRequest request = new EsqlQueryRequest();
        request.profile(true);
        String tsFunction = randomFrom("sum_over_time", "avg_over_time");
        request.query("TS hosts | STATS AVG(" + tsFunction + "(cpu)) BY cluster, bucket(@timestamp, 1minute) | SORT cluster");
        try (var resp = run(request)) {
            EsqlQueryResponse.Profile profile = resp.profile();
            List<DriverProfile> dataProfiles = profile.drivers().stream().filter(d -> d.description().equals("data")).toList();
            assertThat(dataProfiles, not(empty()));
            for (DriverProfile p : dataProfiles) {
                List<OperatorStatus> aggregatorOperators = p.operators()
                    .stream()
                    .filter(s -> s.status() instanceof TimeSeriesAggregationOperator.Status)
                    .toList();
                assertThat(aggregatorOperators, hasSize(1));
                assertThat(aggregatorOperators.getFirst().operator(), containsString("LossySumDoubleGroupingAggregatorFunction"));
            }
        }
    }

    public void testNullMetricsAreSkipped() {
        Settings settings = Settings.builder().put("mode", "time_series").putList("routing_path", List.of("host", "cluster")).build();
        client().admin()
            .indices()
            .prepareCreate("sparse-hosts")
            .setSettings(settings)
            .setMapping(
                "@timestamp",
                "type=date",
                "host",
                "type=keyword,time_series_dimension=true",
                "cluster",
                "type=keyword,time_series_dimension=true",
                "memory",
                "type=long,time_series_metric=gauge",
                "request_count",
                "type=integer,time_series_metric=counter"
            )
            .get();
        List<Doc> sparseDocs = new ArrayList<>();
        // generate 100 docs, 50 will have a null metric
        // TODO: this is all copied from populateIndex(), refactor it sensibly.
        Map<String, String> hostToClusters = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            hostToClusters.put("p" + i, randomFrom("qa", "prod"));
        }
        long timestamp = DEFAULT_DATE_TIME_FORMATTER.parseMillis("2024-04-15T00:00:00Z");
        int numDocs = 100;
        Map<String, Integer> requestCounts = new HashMap<>();
        for (int i = 0; i < numDocs; i++) {
            String host = randomFrom(hostToClusters.keySet());
            timestamp += between(1, 10) * 1000L;
            int requestCount = requestCounts.compute(host, (k, curr) -> {
                if (curr == null) {
                    return randomIntBetween(0, 10);
                } else {
                    return curr + randomIntBetween(1, 10);
                }
            });
            int cpu = randomIntBetween(0, 100);
            ByteSizeValue memory = ByteSizeValue.ofBytes(randomIntBetween(1024, 1024 * 1024));
            String project = randomFrom("project-1", "project-2", "project-3");
            sparseDocs.add(new Doc(List.of(project), host, hostToClusters.get(host), timestamp, requestCount, cpu, memory));
        }

        Randomness.shuffle(sparseDocs);
        for (int i = 0; i < numDocs; i++) {
            Doc doc = sparseDocs.get(i);
            if (i % 2 == 0) {
                client().prepareIndex("sparse-hosts")
                    .setSource("@timestamp", doc.timestamp, "host", doc.host, "cluster", doc.cluster, "request_count", doc.requestCount)
                    .get();
            } else {
                client().prepareIndex("sparse-hosts")
                    .setSource("@timestamp", doc.timestamp, "host", doc.host, "cluster", doc.cluster, "memory", doc.memory.getBytes())
                    .get();
            }
        }
        client().admin().indices().prepareRefresh("sparse-hosts").get();
        // Control test
        try (EsqlQueryResponse resp = run("""
            TS sparse-hosts
            | WHERE request_count IS NOT NULL
            | STATS sum(rate(request_count)) BY cluster, host
            """)) {
            assertEquals("Control failed, data loading is broken", 50, resp.documentsFound());
        }

        try (EsqlQueryResponse resp = run("""
            TS sparse-hosts
            | STATS sum(max_over_time(memory)) BY cluster, host
            """)) {
            assertEquals("Did not filter nulls on gauge type", 50, resp.documentsFound());
        }

        try (EsqlQueryResponse resp = run("""
            TS sparse-hosts
            | STATS sum(rate(request_count)) BY cluster, host
            """)) {
            assertEquals("Did not filter nulls on counter type", 50, resp.documentsFound());
        }
    }

    public void testTSIDMetadataAttribute() {
        List<ColumnInfoImpl> columns = List.of(
            new ColumnInfoImpl("_tsid", DataType.TSID_DATA_TYPE, null),
            new ColumnInfoImpl("cluster", DataType.KEYWORD, null)
        );

        try (EsqlQueryResponse resp = run(" TS hosts METADATA _tsid | KEEP _tsid, cluster | LIMIT 1")) {
            assertThat(resp.columns(), equalTo(columns));

            List<List<Object>> values = EsqlTestUtils.getValuesList(resp);
            assertThat(values, hasSize(1));
            assertThat(values.getFirst().get(0), Matchers.notNullValue());
            assertThat(values.getFirst().get(1), Matchers.notNullValue());
        }
    }

    public void testGroupByProject() {
        record TimeSeries(String cluster, String host) {

        }
        record Sample(int count, double sum) {

        }
        Map<TimeSeries, Tuple<Sample, Set<String>>> buckets = new HashMap<>();
        for (Doc doc : docs) {
            TimeSeries timeSeries = new TimeSeries(doc.cluster, doc.host);
            buckets.compute(timeSeries, (k, v) -> {
                if (v == null) {
                    return Tuple.tuple(new Sample(1, doc.cpu), Set.copyOf(doc.project));
                } else {
                    Set<String> projects = Sets.union(v.v2(), Sets.newHashSet(doc.project));
                    return Tuple.tuple(new Sample(v.v1().count + 1, v.v1().sum + doc.cpu), projects);
                }
            });
        }
        try (var resp = run("TS host* | STATS avg(avg_over_time(cpu)) BY project")) {
            Map<String, Integer> countPerProject = new HashMap<>();
            Map<String, Double> sumOfAvgPerProject = new HashMap<>();
            for (var e : buckets.entrySet()) {
                Sample sample = e.getValue().v1();
                for (String project : e.getValue().v2()) {
                    countPerProject.merge(project, 1, Integer::sum);
                    sumOfAvgPerProject.merge(project, sample.sum / sample.count, Double::sum);
                }
            }
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            assertThat(rows, hasSize(sumOfAvgPerProject.size()));
            for (List<Object> r : rows) {
                String project = (String) r.get(1);
                double actualAvg = (Double) r.get(0);
                double expectedAvg = sumOfAvgPerProject.get(project) / countPerProject.get(project);
                assertThat(actualAvg, closeTo(expectedAvg, 0.5));
            }
        }
        try (var resp = run("TS host* | STATS avg(avg_over_time(cpu)) BY project, cluster")) {
            record Key(String project, String cluster) {

            }
            Map<Key, Integer> countPerProject = new HashMap<>();
            Map<Key, Double> sumOfAvgPerProject = new HashMap<>();
            for (var e : buckets.entrySet()) {
                Sample sample = e.getValue().v1();
                for (String project : e.getValue().v2()) {
                    Key key = new Key(project, e.getKey().cluster);
                    countPerProject.merge(key, 1, Integer::sum);
                    sumOfAvgPerProject.merge(key, sample.sum / sample.count, Double::sum);
                }
            }
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            assertThat(rows, hasSize(sumOfAvgPerProject.size()));
            for (List<Object> r : rows) {
                Key key = new Key((String) r.get(1), (String) r.get(2));
                double actualAvg = (Double) r.get(0);
                double expectedAvg = sumOfAvgPerProject.get(key) / countPerProject.get(key);
                assertThat(actualAvg, closeTo(expectedAvg, 0.5));
            }
        }
    }

    public void testGroupByProjectAndTBucket() {
        record TimeSeries(String cluster, String host, String tbucket) {

        }
        record Sample(int count, double sum) {

        }
        Map<TimeSeries, Tuple<Sample, Set<String>>> buckets = new HashMap<>();
        var rounding = new Rounding.Builder(TimeValue.timeValueMillis(TimeValue.timeValueMinutes(1).millis())).build().prepareForUnknown();
        for (Doc doc : docs) {
            var tbucket = DEFAULT_DATE_TIME_FORMATTER.formatMillis(rounding.round(doc.timestamp));
            TimeSeries timeSeries = new TimeSeries(doc.cluster, doc.host, tbucket);
            buckets.compute(timeSeries, (k, v) -> {
                if (v == null) {
                    return Tuple.tuple(new Sample(1, doc.cpu), Set.copyOf(doc.project));
                } else {
                    Set<String> projects = Sets.union(v.v2(), Sets.newHashSet(doc.project));
                    return Tuple.tuple(new Sample(v.v1().count + 1, v.v1().sum + doc.cpu), projects);
                }
            });
        }
        try (var resp = run("TS host* | STATS avg(avg_over_time(cpu)) BY project, tbucket(1minute)")) {
            record Key(String project, String tbucket) {

            }
            Map<Key, Integer> countPerProject = new HashMap<>();
            Map<Key, Double> sumOfAvgPerProject = new HashMap<>();
            for (var e : buckets.entrySet()) {
                Sample sample = e.getValue().v1();
                for (String project : e.getValue().v2()) {
                    Key key = new Key(project, e.getKey().tbucket);
                    countPerProject.merge(key, 1, Integer::sum);
                    sumOfAvgPerProject.merge(key, sample.sum / sample.count, Double::sum);
                }
            }
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            assertThat(rows, hasSize(sumOfAvgPerProject.size()));
            for (List<Object> r : rows) {
                Key key = new Key((String) r.get(1), (String) r.get(2));
                double actualAvg = (Double) r.get(0);
                double expectedAvg = sumOfAvgPerProject.get(key) / countPerProject.get(key);
                assertThat(actualAvg, closeTo(expectedAvg, 0.5));
            }
        }
        try (var resp = run("TS host* | STATS avg(avg_over_time(cpu)) BY  tbucket(1minute), project, cluster")) {
            record Key(String project, String cluster, String tbucket) {

            }
            Map<Key, Integer> countPerProject = new HashMap<>();
            Map<Key, Double> sumOfAvgPerProject = new HashMap<>();
            for (var e : buckets.entrySet()) {
                Sample sample = e.getValue().v1();
                for (String project : e.getValue().v2()) {
                    Key key = new Key(project, e.getKey().cluster, e.getKey().tbucket);
                    countPerProject.merge(key, 1, Integer::sum);
                    sumOfAvgPerProject.merge(key, sample.sum / sample.count, Double::sum);
                }
            }
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            assertThat(rows, hasSize(sumOfAvgPerProject.size()));
            for (List<Object> r : rows) {
                Key key = new Key((String) r.get(2), (String) r.get(3), (String) r.get(1));
                double actualAvg = (Double) r.get(0);
                double expectedAvg = sumOfAvgPerProject.get(key) / countPerProject.get(key);
                assertThat(actualAvg, closeTo(expectedAvg, 0.5));
            }
        }

    }

    public void testWithDateTrunc() {
        try (
            var resp1 = run("TS host* | STATS avg(avg_over_time(cpu)) BY cluster, TBUCKET(1minute)");
            var resp2 = run("TS host* | EVAL tbucket = DATE_TRUNC(1m, @timestamp) | STATS avg(avg_over_time(cpu)) BY cluster, tbucket");
        ) {
            record Key(String cluster, String tbucket) {

            }
            Map<Key, Double> results1 = EsqlTestUtils.getValuesList(resp1)
                .stream()
                .collect(Collectors.toMap(e -> new Key((String) e.get(1), (String) e.get(2)), e -> round((Double) e.get(0))));
            Map<Key, Double> results2 = EsqlTestUtils.getValuesList(resp2)
                .stream()
                .collect(Collectors.toMap(e -> new Key((String) e.get(1), (String) e.get(2)), e -> round((Double) e.get(0))));
            assertThat(results1, equalTo(results2));
        }
        try (
            var resp1 = run("TS host* | STATS max(avg_over_time(cpu)) BY TBUCKET(1minute)");
            var resp2 = run("TS host* | EVAL tbucket = DATE_TRUNC(1m, @timestamp) | STATS max(avg_over_time(cpu)) BY tbucket");
        ) {
            Map<String, Double> results1 = EsqlTestUtils.getValuesList(resp1)
                .stream()
                .collect(Collectors.toMap(e -> (String) e.get(1), e -> round((Double) e.get(0))));
            Map<String, Double> results2 = EsqlTestUtils.getValuesList(resp2)
                .stream()
                .collect(Collectors.toMap(e -> (String) e.get(1), e -> round((Double) e.get(0))));
            assertThat(results1, equalTo(results2));
        }
        try (
            var resp1 = run("TS host* | STATS avg(avg_over_time(cpu, 5m)) BY cluster, TBUCKET(1minute)");
            var resp2 = run("TS host* | EVAL tbucket = DATE_TRUNC(1m, @timestamp) | STATS avg(avg_over_time(cpu, 5m)) BY cluster, tbucket");
        ) {
            record Key(String cluster, String tbucket) {

            }
            Map<Key, Double> results1 = EsqlTestUtils.getValuesList(resp1)
                .stream()
                .collect(Collectors.toMap(e -> new Key((String) e.get(1), (String) e.get(2)), e -> round((Double) e.get(0))));
            Map<Key, Double> results2 = EsqlTestUtils.getValuesList(resp2)
                .stream()
                .collect(Collectors.toMap(e -> new Key((String) e.get(1), (String) e.get(2)), e -> round((Double) e.get(0))));
            assertThat(results1, equalTo(results2));
        }
    }

    public void testBareAvgOverTimeByTBucket() {
        record TimeSeries(String cluster, String host, String tbucket) {
            // Cluster and host are dimensions so grouping by both of them is equal to grouping by _tsid (group by all)
        }
        record Sample(int count, double sum) {

        }
        Map<TimeSeries, Sample> buckets = new HashMap<>();
        var rounding = new Rounding.Builder(TimeValue.timeValueMillis(TimeValue.timeValueMinutes(1).millis())).build().prepareForUnknown();
        for (Doc doc : docs) {
            var tbucket = DEFAULT_DATE_TIME_FORMATTER.formatMillis(rounding.round(doc.timestamp));
            TimeSeries timeSeries = new TimeSeries(doc.cluster, doc.host, tbucket);
            buckets.compute(timeSeries, (k, v) -> {
                if (v == null) {
                    return new Sample(1, doc.cpu);
                } else {
                    return new Sample(v.count + 1, v.sum + doc.cpu);
                }
            });
        }
        try (var resp = run("TS host* | STATS avg_over_time(cpu) BY tbucket(1minute)")) {
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            assertThat(rows, hasSize(buckets.size()));

            Map<String, Double> sumOfAvgPerTBucket = new HashMap<>();
            Map<String, Integer> countPerTBucket = new HashMap<>();
            for (List<Object> r : rows) {
                double avgValue = (Double) r.get(0);
                String tbucket = (String) r.get(2);
                sumOfAvgPerTBucket.merge(tbucket, avgValue, Double::sum);
                countPerTBucket.merge(tbucket, 1, Integer::sum);
            }

            Map<String, Double> expectedSumOfAvgPerTBucket = new HashMap<>();
            Map<String, Integer> expectedCountPerTBucket = new HashMap<>();
            for (var e : buckets.entrySet()) {
                Sample sample = e.getValue();
                String tbucket = e.getKey().tbucket;
                double avg = sample.sum / sample.count;
                expectedSumOfAvgPerTBucket.merge(tbucket, avg, Double::sum);
                expectedCountPerTBucket.merge(tbucket, 1, Integer::sum);
            }

            assertThat(countPerTBucket, equalTo(expectedCountPerTBucket));

            for (String tbucket : sumOfAvgPerTBucket.keySet()) {
                assertThat(sumOfAvgPerTBucket.get(tbucket), closeTo(expectedSumOfAvgPerTBucket.get(tbucket), 0.5));
            }
        }
    }

    public void testLoadId() {
        Map<String, Tuple<String, String>> fromEsql = new HashMap<>();
        try (var resp = run("FROM hosts* METADATA _id, _tsid | KEEP _id, _tsid, @timestamp | LIMIT " + docs.size())) {
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            for (List<Object> row : rows) {
                String id = row.get(0).toString();
                String tsid = row.get(1).toString();
                String timestamp = row.get(2).toString();
                fromEsql.put(id, Tuple.tuple(tsid, timestamp));
            }
        }
        var searchResponse = client().prepareSearch("hosts*")
            .addFetchField("_tsid")
            .addFetchField("@timestamp")
            .setSize(docs.size())
            .setFetchSource(false)
            .get();
        Map<String, Tuple<String, String>> fromSearch = new HashMap<>();
        for (SearchHit hit : searchResponse.getHits().getHits()) {
            String id = hit.getId();
            String tsid = hit.getFields().get("_tsid").getValue().toString();
            String timestamp = hit.getFields().get("@timestamp").getValue().toString();
            fromSearch.put(id, Tuple.tuple(tsid, timestamp));
        }
        searchResponse.decRef();
        assertThat(fromEsql, equalTo(fromSearch));
    }

    public void testNonMultipleWindowWithTimeBucket() {
        // 7-second window with 5-second bucket: window is not an exact multiple of the bucket, so the aggregate
        // merges one full bucket plus the boundary bucket's partial channel; output stays at 5s boundaries.
        try (var resp = run("TS host* | STATS avg(avg_over_time(cpu, 7 second)) BY cluster, TBUCKET(5 second)")) {
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            assertThat("expected non-empty results", rows, not(empty()));
            var rounding = new Rounding.Builder(TimeValue.timeValueSeconds(5)).build().prepareForUnknown();
            for (List<Object> row : rows) {
                // row: [avg_value, cluster, tbucket_string]
                String tbucketStr = (String) row.get(2);
                long tbucketMillis = DEFAULT_DATE_TIME_FORMATTER.parseMillis(tbucketStr);
                assertThat(
                    "output timestamp should be at 5-second boundary: " + tbucketStr,
                    rounding.round(tbucketMillis),
                    equalTo(tbucketMillis)
                );
            }
        }
        // Also verify an exact-multiple window still works as before (regression check)
        try (var resp = run("TS host* | STATS avg(avg_over_time(cpu, 10 second)) BY cluster, TBUCKET(5 second)")) {
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            assertThat("expected non-empty results for exact multiple", rows, not(empty()));
        }
    }

    /**
     * The {@code hosts} index has two dimensions, {@code host} and {@code cluster}. A query that groups only by
     * {@code host} must not need {@code cluster}: it succeeds and {@code cluster} never appears in the output. This guards
     * that a {@code TS} query no longer forces every dimension the index has into the plan.
     */
    public void testTsDoesNotResolveDimensionsTheQueryNeverNames() {
        try (var resp = run("TS hosts | STATS peak_memory = max(last_over_time(memory)) BY host | SORT host")) {
            assertColumnNames(resp.columns(), List.of("peak_memory", "host"));
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            assertThat(rows, not(empty()));
        }
    }

    public void testAggregationEmitPartialResultPeriodically() {
        String query = "TS hosts | STATS sum(max_over_time(cpu)) BY host, bucket(@timestamp, 1 minute)";
        Settings basePragma = Settings.builder()
            .put(QueryPragmas.TASK_CONCURRENCY.getKey(), "1")
            .put(QueryPragmas.PAGE_SIZE.getKey(), 1)
            .build();

        EsqlQueryRequest request = new EsqlQueryRequest();
        request.query(query);
        request.profile(true);
        request.acceptedPragmaRisks(true);
        // low keys threshold: non-rate time-series aggs emit periodically (uniqueness is always 0)
        request.pragmas(
            new QueryPragmas(
                Settings.builder().put(basePragma).put(PlannerSettings.PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD.getKey(), 5).build()
            )
        );
        try (var result = run(request)) {
            assertThat(timeSeriesAggEmitCount(result.profile()), greaterThan(dataDriversWithInput(result.profile())));
        }
        // high keys threshold disables periodic emit completely (one finish emit per data driver)
        request.pragmas(
            new QueryPragmas(
                Settings.builder()
                    .put(basePragma)
                    .put(PlannerSettings.PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD.getKey(), Integer.MAX_VALUE)
                    .build()
            )
        );
        try (var result = run(request)) {
            assertThat(timeSeriesAggEmitCount(result.profile()), equalTo(dataDriversWithInput(result.profile())));
        }
    }

    public void testEmitRatePeriodically() {
        EsqlQueryRequest request = new EsqlQueryRequest();
        request.query("TS hosts | STATS sum(rate(request_count)) BY host, bucket=bucket(@timestamp, 1 minute) | SORT host, bucket");
        request.profile(true);
        request.acceptedPragmaRisks(true);
        final List<List<Object>> coordinatorResults;
        try (var coordinatorResp = run(request)) {
            coordinatorResults = EsqlTestUtils.getValuesList(coordinatorResp);
        }
        for (boolean singlePass : new boolean[] { false, true }) {
            request.pragmas(
                new QueryPragmas(
                    Settings.builder()
                        .put(QueryPragmas.TASK_CONCURRENCY.getKey(), "1")
                        .put(QueryPragmas.PAGE_SIZE.getKey(), 1)
                        .put(PlannerSettings.PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD.getKey(), 1)
                        .put(QueryPragmas.TIME_SERIES_SINGLE_PASS.getKey(), singlePass)
                        .build()
                )
            );
            try (var result = run(request)) {
                assertThat(EsqlTestUtils.getValuesList(result), equalTo(coordinatorResults));
                assertThat(
                    "single pass [" + singlePass + "]",
                    timeSeriesAggEmitCount(result.profile()),
                    lessThanOrEqualTo(processedSlices(result.profile()))
                );
            }
        }
    }

    private static long processedSlices(EsqlQueryResponse.Profile profile) {
        long slices = 0;
        for (DriverProfile dataNode : profile.drivers().stream().filter(d -> d.description().equals("data")).toList()) {
            List<OperatorStatus> sources = dataNode.operators().stream().filter(o -> o.status() instanceof LuceneOperator.Status).toList();
            assertThat(sources, hasSize(1));
            slices += ((LuceneOperator.Status) sources.get(0).status()).processedSlices();
        }
        return slices;
    }

    private static long timeSeriesAggEmitCount(EsqlQueryResponse.Profile profile) {
        return timeSeriesAggStatuses(profile).stream().mapToLong(HashAggregationOperator.Status::emitCount).sum();
    }

    private static long dataDriversWithInput(EsqlQueryResponse.Profile profile) {
        return timeSeriesAggStatuses(profile).stream().filter(s -> s.rowsReceived() > 0).count();
    }

    private static List<HashAggregationOperator.Status> timeSeriesAggStatuses(EsqlQueryResponse.Profile profile) {
        List<DriverProfile> dataNodes = profile.drivers().stream().filter(d -> d.description().equals("data")).toList();
        assertThat(dataNodes, not(empty()));
        List<HashAggregationOperator.Status> statuses = new ArrayList<>();
        for (DriverProfile dataNode : dataNodes) {
            List<OperatorStatus> hashOperator = dataNode.operators()
                .stream()
                .filter(o -> o.operator().startsWith(TimeSeriesAggregationOperator.class.getSimpleName()))
                .toList();
            assertThat(hashOperator, hasSize(1));
            statuses.add((HashAggregationOperator.Status) hashOperator.get(0).status());
        }
        return statuses;
    }

    public void testTsInfoLimitBoundsSampledSeries() {
        String index = "many-hosts";
        int numShards = between(2, 5);
        Settings indexSettings = Settings.builder()
            .put("mode", "time_series")
            .putList("routing_path", List.of("host", "cluster"))
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numShards)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .build();
        client().admin()
            .indices()
            .prepareCreate(index)
            .setSettings(indexSettings)
            .setMapping(
                "@timestamp",
                "type=date",
                "host",
                "type=keyword,time_series_dimension=true",
                "cluster",
                "type=keyword,time_series_dimension=true",
                "cpu",
                "type=double,time_series_metric=gauge",
                "memory",
                "type=long,time_series_metric=gauge",
                "request_count",
                "type=integer,time_series_metric=counter"
            )
            .get();
        List<String> clusters = List.of("qa", "prod");
        int numHosts = 200;
        int numSeries = numHosts * clusters.size();
        long timestamp = DEFAULT_DATE_TIME_FORMATTER.parseMillis("2024-04-15T00:00:00Z");
        var bulk = client().prepareBulk();
        for (int h = 0; h < numHosts; h++) {
            for (String cluster : clusters) {
                int docsPerSeries = between(1, 3);
                for (int d = 0; d < docsPerSeries; d++) {
                    bulk.add(
                        client().prepareIndex(index)
                            .setSource(
                                "@timestamp",
                                timestamp + d * 1000L,
                                "host",
                                "h" + h,
                                "cluster",
                                cluster,
                                "cpu",
                                randomIntBetween(0, 100),
                                "memory",
                                randomIntBetween(1024, 1024 * 1024),
                                "request_count",
                                randomIntBetween(0, 1000)
                            )
                    );
                }
            }
        }
        var bulkResponse = bulk.get();
        assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
        client().admin().indices().prepareRefresh(index).get();

        int minRows = between(1, 5);
        int multiplier = between(1, 3);
        int limit = between(1, 5);
        int threshold = Math.max(minRows, limit * multiplier);
        updateClusterSettings(
            Settings.builder()
                .put(PlannerSettings.TS_INFO_SAMPLE_MIN_ROWS.getKey(), minRows)
                .put(PlannerSettings.TS_INFO_SAMPLE_LIMIT_MULTIPLIER.getKey(), multiplier)
                // the documents are older than the most recent day that TS_INFO reads by default
                .put(EsqlFlags.ESQL_METRICS_INFO_MAX_TIME_RANGE.getKey(), TimeValue.MINUS_ONE)
        );
        try {
            EsqlQueryRequest request = new EsqlQueryRequest();
            request.profile(true);
            request.query("TS " + index + " | TS_INFO | LIMIT " + limit);
            try (var resp = run(request)) {
                assertThat(EsqlTestUtils.getValuesList(resp), hasSize(limit));
                List<DriverProfile> drivers = resp.profile().drivers();
                List<DriverProfile> dataDrivers = drivers.stream().filter(d -> d.description().equals("data")).toList();
                assertThat(dataDrivers, not(empty()));
                int dataDriversAtCap = 0;
                for (DriverProfile driver : drivers) {
                    List<OperatorStatus> ops = driver.operators();
                    for (int i = 0; i < ops.size(); i++) {
                        if (ops.get(i).status() instanceof TsInfoOperator.Status tsInfo) {
                            if (tsInfo.mode() == TsInfoOperator.Mode.INITIAL) {
                                LimitOperator.Status sample = null;
                                for (int j = i - 1; j >= 0 && sample == null; j--) {
                                    if (ops.get(j).status() instanceof LimitOperator.Status s) {
                                        sample = s;
                                    }
                                }
                                assertNotNull(driver.description() + ": no LimitOperator before " + ops.get(i).operator(), sample);
                                assertThat(driver.description(), sample.limit(), equalTo(threshold));
                                assertThat(driver.description(), sample.rowsEmitted(), Matchers.lessThanOrEqualTo((long) threshold));
                                assertThat(driver.description(), tsInfo.rowsReceived(), equalTo(sample.rowsEmitted()));
                                assertThat(
                                    driver.description(),
                                    ops.get(i).operator(),
                                    equalTo(
                                        "TsInfoOperator[mode=INITIAL, partialEmitThreshold="
                                            + TsInfoOperator.DEFAULT_PARTIAL_EMIT_THRESHOLD
                                            + "]"
                                    )
                                );
                                if (sample.rowsEmitted() == threshold) {
                                    dataDriversAtCap++;
                                }
                            } else {
                                int expectedLimit = driver.description().equals("node_reduce") ? threshold : limit;
                                assertThat(
                                    driver.description(),
                                    ops.get(i).operator(),
                                    equalTo("TsInfoOperator[mode=FINAL, limit=" + expectedLimit + "]")
                                );
                                assertThat(driver.description(), tsInfo.rowsEmitted(), Matchers.lessThanOrEqualTo((long) expectedLimit));
                            }
                        }
                    }
                }
                // every series lands in some data driver, so with fewer than numSeries / threshold drivers one of them must overflow
                if ((long) dataDrivers.size() * threshold < numSeries) {
                    assertThat(dataDriversAtCap, Matchers.greaterThan(0));
                }
            }
        } finally {
            updateClusterSettings(
                Settings.builder()
                    .putNull(PlannerSettings.TS_INFO_SAMPLE_MIN_ROWS.getKey())
                    .putNull(PlannerSettings.TS_INFO_SAMPLE_LIMIT_MULTIPLIER.getKey())
                    .putNull(EsqlFlags.ESQL_METRICS_INFO_MAX_TIME_RANGE.getKey())
            );
        }
    }

    public void testInfoCommandsLimitTimeRange() {
        for (String timestampType : List.of("date", "date_nanos")) {
            String index = "info-time-range-" + timestampType;
            long now = System.currentTimeMillis();
            client().admin()
                .indices()
                .prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("mode", "time_series")
                        .putList("routing_path", List.of("host"))
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                        .put(
                            IndexSettings.TIME_SERIES_START_TIME.getKey(),
                            Instant.ofEpochMilli(now - TimeValue.timeValueDays(3).millis()).toString()
                        )
                        .put(
                            IndexSettings.TIME_SERIES_END_TIME.getKey(),
                            Instant.ofEpochMilli(now + TimeValue.timeValueHours(1).millis()).toString()
                        )
                )
                .setMapping(
                    "@timestamp",
                    "type=" + timestampType,
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "stale_metric",
                    "type=double,time_series_metric=gauge",
                    "old_metric",
                    "type=double,time_series_metric=gauge",
                    "new_metric",
                    "type=double,time_series_metric=gauge"
                )
                .get();
            long twoDaysAgo = now - TimeValue.timeValueDays(2).millis();
            long threeHoursAgo = now - TimeValue.timeValueHours(3).millis();
            long tenMinutesAgo = now - TimeValue.timeValueMinutes(10).millis();
            var bulk = client().prepareBulk();
            bulk.add(client().prepareIndex(index).setSource("@timestamp", twoDaysAgo, "host", "h0", "stale_metric", 0.0));
            bulk.add(client().prepareIndex(index).setSource("@timestamp", threeHoursAgo, "host", "h1", "old_metric", 1.0));
            bulk.add(client().prepareIndex(index).setSource("@timestamp", tenMinutesAgo, "host", "h2", "new_metric", 2.0));
            var bulkResponse = bulk.get();
            assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
            client().admin().indices().prepareRefresh(index).get();

            // The cap is a day by default, so no time range in the request reads the last day
            assertInfo(index, null, "old_metric", "new_metric");
            // A range wider than a day is narrowed to its most recent day
            assertInfo(index, timestampRange(now - TimeValue.timeValueDays(3).millis(), now + 60_000), "old_metric", "new_metric");
            // A range within a day is kept, however far back it is
            long sixtyHoursAgo = now - TimeValue.timeValueHours(60).millis();
            long fortyHoursAgo = now - TimeValue.timeValueHours(40).millis();
            assertInfo(index, timestampRange(sixtyHoursAgo, fortyHoursAgo), "stale_metric");
            // and so is one that a WHERE on @timestamp asks for
            assertInfoWhere(index, timestampWhere(sixtyHoursAgo, fortyHoursAgo), null, "stale_metric");

            try {
                // Without a cap, everything is read
                updateClusterSettings(Settings.builder().put(EsqlFlags.ESQL_METRICS_INFO_MAX_TIME_RANGE.getKey(), TimeValue.MINUS_ONE));
                assertInfo(index, null, "stale_metric", "old_metric", "new_metric");

                updateClusterSettings(Settings.builder().put(EsqlFlags.ESQL_METRICS_INFO_MAX_TIME_RANGE.getKey(), "1h"));
                // No time range in the request reads the last hour
                assertInfo(index, null, "new_metric");
                // A range wider than the cap is narrowed to its most recent hour
                assertInfo(index, timestampRange(now - TimeValue.timeValueHours(4).millis(), now + 60_000), "new_metric");
                assertInfo(
                    index,
                    timestampRange(now - TimeValue.timeValueHours(5).millis(), now - TimeValue.timeValueMinutes(150).millis()),
                    "old_metric"
                );
                assertInfo(index, QueryBuilders.rangeQuery("@timestamp").gte("now-1d"), "new_metric");
                assertInfo(index, QueryBuilders.rangeQuery("@timestamp").gte("now-1d").lte("now"), "new_metric");
                assertInfo(index, timestampRange(now - TimeValue.timeValueMinutes(30).millis(), now + 60_000), "new_metric");

                // A WHERE on @timestamp asks for a time range the same way that the request filter does
                long fiveHoursAgo = now - TimeValue.timeValueHours(5).millis();
                long twoAndAHalfHoursAgo = now - TimeValue.timeValueMinutes(150).millis();
                assertInfoWhere(index, timestampWhere(fiveHoursAgo, twoAndAHalfHoursAgo), null, "old_metric");
                assertInfoWhere(index, timestampWhere(now - TimeValue.timeValueHours(4).millis(), now + 60_000), null, "new_metric");
                // Without an end the range ends now, and without a start it goes back further than the cap
                assertInfoWhere(index, "@timestamp >= NOW() - 4 hours", null, "new_metric");
                assertInfoWhere(index, "@timestamp <= \"" + Instant.ofEpochMilli(twoAndAHalfHoursAgo) + "\"", null, "old_metric");
                // With a request filter too, the range is the one that both allow
                assertInfoWhere(
                    index,
                    timestampWhere(fiveHoursAgo, twoAndAHalfHoursAgo),
                    timestampRange(now - TimeValue.timeValueHours(6).millis(), now + 60_000),
                    "old_metric"
                );

                EsqlQueryRequest request = new EsqlQueryRequest();
                request.query("TS " + index + " | METRICS_INFO");
                request.profile(true);
                try (var resp = run(request)) {
                    List<String> queries = resp.profile()
                        .drivers()
                        .stream()
                        .flatMap(driver -> driver.operators().stream())
                        .map(OperatorStatus::status)
                        .filter(LuceneSourceOperator.Status.class::isInstance)
                        .flatMap(status -> ((LuceneSourceOperator.Status) status).processedQueries().stream())
                        .toList();
                    assertThat(queries, not(empty()));
                    assertThat(String.join(" ", queries), containsString("@timestamp"));
                }
            } finally {
                updateClusterSettings(Settings.builder().putNull(EsqlFlags.ESQL_METRICS_INFO_MAX_TIME_RANGE.getKey()));
            }
        }
    }

    private static QueryBuilder timestampRange(long fromMillis, long toMillis) {
        return QueryBuilders.rangeQuery("@timestamp")
            .gte(Instant.ofEpochMilli(fromMillis).toString())
            .lte(Instant.ofEpochMilli(toMillis).toString());
    }

    private static String timestampWhere(long fromMillis, long toMillis) {
        return "@timestamp >= \"" + Instant.ofEpochMilli(fromMillis) + "\" AND @timestamp <= \"" + Instant.ofEpochMilli(toMillis) + "\"";
    }

    private void assertInfo(String index, QueryBuilder filter, String... metrics) {
        assertInfoWhere(index, null, filter, metrics);
    }

    private void assertInfoWhere(String index, String where, QueryBuilder filter, String... metrics) {
        for (String command : List.of("METRICS_INFO", "TS_INFO")) {
            EsqlQueryRequest request = new EsqlQueryRequest();
            request.query("TS " + index + (where == null ? "" : " | WHERE " + where) + " | " + command);
            if (filter != null) {
                request.filter(filter);
            }
            try (var resp = run(request)) {
                List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
                if (command.equals("METRICS_INFO")) {
                    assertThat(rows.stream().map(row -> (String) row.get(0)).toList(), containsInAnyOrder(metrics));
                } else {
                    assertThat(rows, hasSize(metrics.length));
                }
            }
        }
    }

    /**
     * group_left copies the one side's labels over the many side's: two many side series left with the same labels fail the
     * query, as in Prometheus, rather than come back as two series with one label set. Prometheus matches before it compares,
     * so a comparison no series passes fails too; copying a label the series agree on keeps them apart.
     */
    public void testPromqlGroupLeftLabelCollisionFails() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-group-left-collision";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "optional", "east", "tx", 1.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "optional", "east", "tx", 3.0);
        refresh(index);

        for (String expression : List.of(
            "tx * on(cluster) group_left(host) sum by (cluster) (tx)",
            "tx > on(cluster) group_left(host) (sum by (cluster) (tx) * 100)"
        )) {
            var error = expectThrows(Exception.class, () -> run(promqlQuery(index, expression)));
            assertThat(error.getMessage(), containsString("multiple matches for labels: grouping labels must ensure unique matches"));
        }
        try (
            EsqlQueryResponse response = run(
                promqlQuery(index, "tx * on(cluster) group_left(optional) sum by (cluster, optional) (tx)")
                    + " | KEEP result, optional | SORT result"
            )
        ) {
            assertThat(EsqlTestUtils.getValuesList(response), equalTo(List.of(List.of(4.0, "east"), List.of(12.0, "east"))));
        }
    }

    /**
     * label_replace and label_join may overwrite a label of a by() aggregation or of the source series: two series left with
     * one label set fail the query, as in Prometheus, before an aggregation reads them. A label the source does not map
     * is only ever added.
     */
    public void testPromqlRelabelOverwritingLabelFailsOnRepeatedLabelSets() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-relabel-overwrite";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "region", "east", "tx", 1.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "region", "east", "tx", 3.0);
        refresh(index);

        assertPromqlColumns(
            index,
            "label_replace(sum by (host) (tx), \"host\", \"h-$1\", \"host\", \"(.*)\")",
            "host",
            List.of(List.of(1.0, "h-a"), List.of(3.0, "h-b"))
        );
        assertPromqlColumns(
            index,
            "label_join(sum by (host, region) (tx), \"host\", \"-\", \"host\", \"region\")",
            "host",
            List.of(List.of(1.0, "a-east"), List.of(3.0, "b-east"))
        );
        assertPromqlColumns(
            index,
            "topk(1, label_replace(sum by (host) (tx), \"host\", \"h-$1\", \"host\", \"(.*)\"))",
            "host",
            List.of(List.of(3.0, "h-b"))
        );
        // Over a without() aggregation and over nodes dropping the metric name the series are checked all the same, and a
        // label a relabel below wrote is one the series hold.
        for (String kept : List.of(
            "label_replace(sum without (cluster) (tx), \"host\", \"h-$1\", \"host\", \"(.*)\")",
            "label_replace(abs(tx), \"host\", \"h-$1\", \"host\", \"(.*)\")",
            "label_replace(max_over_time(tx[5m]) * 1, \"host\", \"h-$1\", \"host\", \"(.*)\")"
        )) {
            assertPromqlColumns(index, kept, "host", List.of(List.of(1.0, "h-a"), List.of(3.0, "h-b")));
        }
        // A label a relabel below a without() wrote is held in the label container, which no output column lists.
        assertPromqlColumns(
            index,
            "label_replace(sum without (host) (label_replace(tx, \"tier\", \"$1\", \"host\", \"(.*)\")), \"tier\", \"t-$1\", \"tier\","
                + " \"(.*)\")",
            "tier",
            List.of(List.of(1.0, "t-a"), List.of(3.0, "t-b"))
        );
        for (String merging : List.of(
            "label_replace(sum without (host) (label_replace(tx, \"tier\", \"$1\", \"host\", \"(.*)\")), \"tier\", \"same\", \"\", \"\")",
            "label_join(abs(sum without (host) (label_replace(tx, \"tier\", \"$1\", \"host\", \"(.*)\"))), \"tier\", \"-\", \"region\")",
            "label_replace(sum by (host) (tx), \"host\", \"x\", \"host\", \".*\")",
            "sum by (region) (label_replace(tx, \"host\", \"x\", \"host\", \".*\"))",
            "label_replace(sum without (cluster) (tx), \"host\", \"x\", \"host\", \".*\")",
            "label_join(sum without (cluster) (tx), \"host\", \"-\", \"region\")",
            "label_replace(abs(tx), \"host\", \"x\", \"host\", \".*\")",
            "label_replace(max_over_time(tx[5m]) * 1, \"host\", \"x\", \"host\", \".*\")",
            "label_replace(label_replace(label_replace(tx, \"tier\", \"$1\", \"host\", \"(.*)\"), \"host\", \"\", \"\", \"\"),"
                + " \"tier\", \"same\", \"\", \"\")"
        )) {
            var error = expectThrows(Exception.class, () -> run(promqlQuery(index, merging)));
            assertThat(error.getMessage(), containsString("vector cannot contain metrics with the same labelset"));
        }
        assertPromqlColumns(
            index,
            "sum by (tier) (label_replace(tx, \"tier\", \"t-$1\", \"host\", \"(.*)\"))",
            "tier",
            List.of(List.of(1.0, "t-a"), List.of(3.0, "t-b"))
        );

        // The source stores no name, yet the series of a union of two metrics carry one each: a relabel onto __name__ over it
        // can leave a series of tx and one of rx alike, which Prometheus fails. Over one metric the series stay apart.
        String metrics = "promql-relabel-overwrite-metrics";
        assertAcked(
            indicesAdmin().prepareCreate(metrics)
                .setSettings(
                    Settings.builder()
                        .put("index.mode", "time_series")
                        .putList("index.routing_path", "cluster", "host")
                        .put("index.time_series.start_time", "2024-05-10T00:00:00Z")
                        .put("index.time_series.end_time", "2024-05-10T01:00:00Z")
                )
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "cluster",
                    "type=keyword,time_series_dimension=true",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "tx",
                    "type=double,time_series_metric=gauge",
                    "rx",
                    "type=double,time_series_metric=gauge"
                )
        );
        indexPromqlSample(metrics, "cluster", "prod", "host", "a", "tx", 1.0, "rx", 3.0);
        refresh(metrics);
        String union = "tx or on (__name__) rx";
        for (String merging : List.of(
            "label_replace(" + union + ", \"__name__\", \"same\", \"\", \"\")",
            "sum by (cluster) (label_replace(" + union + ", \"__name__\", \"same\", \"\", \"\"))",
            "count(label_replace(" + union + ", \"__name__\", \"same\", \"\", \"\"))",
            "label_join(" + union + ", \"__name__\", \"-\", \"cluster\")"
        )) {
            var error = expectThrows(Exception.class, () -> run(promqlQuery(metrics, merging)));
            assertThat(merging, error.getMessage(), containsString("vector cannot contain metrics with the same labelset"));
        }
        assertPromqlColumns(metrics, "label_replace(tx, \"__name__\", \"same\", \"\", \"\")", "__name__", List.of(List.of(1.0, "same")));
    }

    /**
     * A relabel keeps every series of its operand, two holding the same sample too: an aggregation over it reads each of them,
     * whatever labels it groups by.
     */
    public void testPromqlRelabelKeepsSeriesHoldingEqualSamples() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-relabel-equal-samples";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "tx", 2.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "tx", 2.0);
        refresh(index);

        assertPromqlColumns(index, "sum by (tier) (label_replace(tx, \"tier\", \"t\", \"\", \"\"))", "tier", List.of(List.of(4.0, "t")));
        assertPromqlColumns(index, "sum by (tier) (label_join(tx, \"tier\", \"-\", \"cluster\"))", "tier", List.of(List.of(4.0, "prod")));
        // The label a without() keeps travels in the label container, so the value alone is read here.
        assertPromqlValue(index, "sum without (host) (label_replace(tx, \"tier\", \"t\", \"\", \"\"))", 4.0);
        assertPromqlValue(index, "count(label_replace(tx, \"tier\", \"t\", \"\", \"\"))", 2.0);
        assertPromqlValue(index, "count(label_replace(abs(tx), \"tier\", \"$1\", \"cluster\", \"(.*)\"))", 2.0);
        assertPromqlValue(index, "count(label_replace(max_over_time(tx[5m]), \"tier\", \"$1\", \"cluster\", \"(.*)\"))", 2.0);
    }

    /**
     * A function or an operator drops the metric name. Where the name is a label of its own, as a relabel writes one or a
     * by (__name__) outputs one, two series it alone kept apart are left with one label set, which fails the query, as in
     * Prometheus.
     */
    public void testPromqlDroppedMetricNameFailsOnRepeatedLabelSets() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-name-drop";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "tx", 1.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "tx", 3.0);
        refresh(index);

        String named = "label_replace(tx, \"__name__\", \"$1\", \"host\", \"(.*)\")";
        String onlyNamed = "label_replace(" + named + ", \"host\", \"\", \"\", \"\")";
        // The name keeps the two series apart, and so does the host under a name drop.
        assertPromqlColumns(index, onlyNamed, "__name__", List.of(List.of(1.0, "a"), List.of(3.0, "b")));
        assertRowsAnyOrder(promqlQuery(index, "abs(" + named + ")") + " | KEEP result", List.of(List.of(1.0), List.of(3.0)));
        assertRowsAnyOrder(promqlQuery(index, named + " * 2") + " | KEEP result", List.of(List.of(2.0), List.of(6.0)));
        // An aggregation above asks for fewer labels than the series hold: the host still keeps them apart.
        assertPromqlValue(index, "sum by (__name__) (abs(" + named + "))", 4.0);
        assertPromqlValue(index, "sum without (host) (abs(" + named + "))", 4.0);
        assertPromqlValue(index, "sum by (__name__, cluster) (" + named + " * 2)", 8.0);
        assertPromqlValue(index, "sum(abs(" + named + "))", 4.0);
        assertPromqlValue(index, "count(" + named + " > bool 0)", 2.0);
        assertPromqlValue(index, "max by (cluster) (-" + named + ")", -1.0);
        for (String merging : List.of(
            "abs(" + onlyNamed + ")",
            onlyNamed + " * 2",
            onlyNamed + " > bool 0",
            "-" + onlyNamed,
            "abs(topk(2, " + onlyNamed + "))",
            "abs(sum by (__name__, cluster) (" + named + "))",
            "sum(abs(" + onlyNamed + "))",
            "abs(count_values(\"__name__\", tx))"
        )) {
            var error = expectThrows(Exception.class, () -> run(promqlQuery(index, merging)));
            assertThat(error.getMessage(), containsString("vector cannot contain metrics with the same labelset"));
        }

        // The same for a name the source stores, once an aggregation outputs it for the series of two metrics.
        String stored = "promql-name-drop-stored";
        createOptionalLabelMetricsIndex(stored);
        indexPromqlSample(stored, "cluster", "prod", "host", "a", "__name__", "tx", "tx", 1.0);
        indexPromqlSample(stored, "cluster", "prod", "host", "b", "__name__", "rx", "rx", 3.0);
        refresh(stored);
        assertPromqlColumns(stored, "sum by (__name__) (tx or rx)", "__name__", List.of(List.of(1.0, "tx"), List.of(3.0, "rx")));
        var error = expectThrows(Exception.class, () -> run(promqlQuery(stored, "abs(sum by (__name__) (tx or rx))")));
        assertThat(error.getMessage(), containsString("vector cannot contain metrics with the same labelset"));
        // A match on __name__ pairs each branch of a union with its own metric, and the division drops the name it matched on.
        String union = "(tx{host=\"a\"} or rx{host=\"b\"})";
        error = expectThrows(Exception.class, () -> run(promqlQuery(stored, union + " / on (__name__, cluster) " + union)));
        assertThat(error.getMessage(), containsString("vector cannot contain metrics with the same labelset"));
        // The same between aggregates that keep the name as a column of their own.
        String byName = "sum by (__name__, cluster) (tx or rx)";
        error = expectThrows(Exception.class, () -> run(promqlQuery(stored, byName + " / on (__name__, cluster) " + byName)));
        assertThat(error.getMessage(), containsString("vector cannot contain metrics with the same labelset"));
        // A relabel to labels.host reading the name under abs: abs's duplicate check drops the name, and Prometheus' labels.host
        // is what keeps tx and rx apart there, so the relabel cannot be left out of the sum.
        error = expectThrows(
            Exception.class,
            () -> run(
                promqlQuery(
                    stored,
                    "sum by (cluster) (abs(label_replace(sum by (__name__, cluster) (tx or rx), \"labels.host\", \"$1\", "
                        + "\"__name__\", \"(.*)\")))"
                )
            )
        );
        assertThat(
            error.getMessage(),
            containsString("destination [labels.host] in call to function [label_replace] names the label [host]")
        );
        // A row without a value is no series: the two an operator folded over both metrics leaves, one for each name, do not
        // fail the query, with a value drop of the name or with a comparison.
        for (String folded : List.of(
            "sum by (__name__, cluster) (tx) / sum by (__name__, cluster) (rx)",
            "sum by (__name__, cluster) (tx) > bool sum by (__name__, cluster) (rx)"
        )) {
            run(promqlQuery(stored, folded)).close();
        }

        // A match on __name__ pairs each metric's series with its own, and arithmetic drops the name it matched on: the
        // pairs of two metrics alike in the cluster the result keeps leave one label set twice. A filter comparison keeps it.
        String families = "promql-name-drop-matched";
        createOptionalLabelMetricsIndex(families);
        indexPromqlSample(families, "cluster", "prod", "host", "a", "__name__", "m1", "optional", "x", "tx", 2.0);
        indexPromqlSample(families, "cluster", "prod", "host", "a", "__name__", "m2", "optional", "y", "tx", 4.0);
        refresh(families);
        for (String matched : List.of("tx / on(__name__, cluster) tx", "tx > bool on(__name__, cluster) tx")) {
            var duplicate = expectThrows(Exception.class, () -> run(promqlQuery(families, matched)));
            assertThat(matched, duplicate.getMessage(), containsString("vector cannot contain metrics with the same labelset"));
        }
        assertRowsAnyOrder(promqlQuery(families, "tx >= on(__name__, cluster) tx") + " | KEEP result", List.of(List.of(2.0), List.of(4.0)));

        // Where no source stores the name, the series of a union of two metrics carry one each: a node dropping the name leaves
        // a series of tx and one of rx alike, as in Prometheus. An aggregate, a union deduplicated without the name, and and or
        // unless keep them apart.
        String fields = "promql-name-drop-fields";
        assertAcked(
            indicesAdmin().prepareCreate(fields)
                .setSettings(
                    Settings.builder()
                        .put("index.mode", "time_series")
                        .putList("index.routing_path", "cluster", "host")
                        .put("index.time_series.start_time", "2024-05-10T00:00:00Z")
                        .put("index.time_series.end_time", "2024-05-10T01:00:00Z")
                )
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "cluster",
                    "type=keyword,time_series_dimension=true",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "tx",
                    "type=double,time_series_metric=gauge",
                    "rx",
                    "type=double,time_series_metric=gauge"
                )
        );
        indexPromqlSample(fields, "cluster", "qa", "host", "a", "tx", 1.0, "rx", 3.0);
        refresh(fields);
        String metrics = "(tx or on (__name__) rx)";
        for (String dropping : List.of(
            "abs" + metrics,
            "ceil" + metrics,
            metrics + " * 2",
            "-" + metrics,
            "sum without (host) (abs" + metrics + ")",
            // the operator joins its operands here: the join drops the name of the union's series
            metrics + " > bool 0",
            "clamp_min(" + metrics + ", 0)",
            "abs(" + metrics + " and on (cluster, host) tx)"
        )) {
            var duplicate = expectThrows(Exception.class, () -> run(promqlQuery(fields, dropping)));
            assertThat(dropping, duplicate.getMessage(), containsString("vector cannot contain metrics with the same labelset"));
        }
        assertPromqlValue(fields, "sum by (cluster, host) " + metrics, 4.0);
        assertRowsAnyOrder(promqlQuery(fields, "abs(tx or rx)") + " | KEEP result", List.of(List.of(1.0)));
        assertRowsAnyOrder(promqlQuery(fields, "abs(tx unless on (__name__) rx)") + " | KEEP result", List.of(List.of(1.0)));
        assertRowsAnyOrder(promqlQuery(fields, "abs(tx and on (__name__) rx)") + " | KEEP result", List.of());
        assertRowsAnyOrder(promqlQuery(fields, "abs(sum without (host) " + metrics + ")") + " | KEEP result", List.of(List.of(4.0)));
    }

    /**
     * A histogram function directly over a relabel keeps the label the relabel wrote, and two bucket series the relabel leaves
     * with one label set still fail the query, as in Prometheus.
     */
    public void testPromqlHistogramOverRelabel() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-histogram-relabel";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "le", "1", "tx", 1.0);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "le", "+Inf", "tx", 2.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "le", "1", "tx", 2.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "le", "+Inf", "tx", 2.0);
        refresh(index);

        // The median of host a is the bound of its first bucket, the one of host b half way into it.
        assertPromqlColumns(
            index,
            "histogram_quantile(0.5, label_replace(tx, \"tier\", \"t-$1\", \"host\", \"(.*)\"))",
            "tier",
            List.of(List.of(0.5, "t-b"), List.of(1.0, "t-a"))
        );
        for (String merging : List.of(
            "histogram_quantile(0.5, label_replace(tx, \"host\", \"x\", \"\", \"\"))",
            "histogram_fraction(0, 1, label_join(tx, \"host\", \"\", \"region\"))"
        )) {
            var error = expectThrows(Exception.class, () -> run(promqlQuery(index, merging)));
            assertThat(error.getMessage(), containsString("vector cannot contain metrics with the same labelset"));
        }
    }

    /** A relabel over an aggregated result keeps its series, whether or not the regex matches, and composes under operators. */
    public void testPromqlLabelReplaceOverAggregatesKeepsSeries() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-relabel-aggregates";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "tx", 10.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "tx", 20.0);
        refresh(index);

        assertPromqlColumns(
            index,
            "label_replace(sum by (cluster)(tx), \"role\", \"$1\", \"cluster\", \"(.+)\")",
            "cluster, role",
            List.of(List.of(30.0, "prod", "prod"))
        );
        assertPromqlColumns(
            index,
            "label_replace(sum by (cluster)(tx), \"role\", \"v\", \"cluster\", \"nomatch\")",
            "cluster",
            List.of(List.of(30.0, "prod"))
        );
        // "$1" with no capture group expands to empty, which deletes the destination: the result still matches the left side.
        assertPromqlColumns(
            index,
            "(sum by (cluster)(tx)) / label_replace(sum by (cluster)(tx), \"role\", \"$1\", \"cluster\", \".+\")",
            "cluster",
            List.of(List.of(1.0, "prod"))
        );
        for (String collapsed : List.of(
            "label_replace(min(sum by (cluster)(tx)), \"role\", \"v\", \"host\", \"nomatch\")",
            "label_replace(min(ceil(avg(tx))), \"role\", \"v\", \"host\", \"nomatch\")"
        )) {
            try (EsqlQueryResponse response = run(promqlQuery(index, collapsed) + " | KEEP result")) {
                assertThat(EsqlTestUtils.getValuesList(response), hasSize(1));
            }
        }
    }

    /** (... or ...) * scalar must pin UnionAll layout before the composed Eval (#158164). */
    public void testPromqlOrUnderArithmetic() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-or-under-arithmetic";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "tx", 10.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "tx", 20.0);
        refresh(index);
        assertRowsAnyOrder(promqlQuery(index, "(tx or (tx * 0)) * 2") + " | KEEP result", List.of(List.of(20.0), List.of(40.0)));
    }

    /** (agg or agg) under arithmetic / join must keep a pin-safe UnionAll layout. */
    public void testPromqlOrUnderArithmeticJoin() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-or-under-arithmetic-join";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "tx", 10.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "tx", 20.0);
        refresh(index);
        // join path: or x by-agg vector (series-preserving so labels match)
        assertRowsAnyOrder(
            promqlQuery(index, "((max by (cluster)(tx)) or (min by (cluster)(tx))) * (min by (cluster) (floor(tx)))")
                + " | KEEP result, cluster",
            List.of(List.of(200.0, "prod"))
        );
        // grafanalabs-shaped ratio of or-chains
        assertRowsAnyOrder(
            promqlQuery(
                index,
                "((max by (cluster)(tx)) or (min by (cluster)(tx)))"
                    + " / (((max by (cluster)(tx)) or (min by (cluster)(tx)))"
                    + " + ((max by (cluster)(tx)) or (min by (cluster)(tx))))"
            ) + " | KEEP result, cluster",
            List.of(List.of(0.5, "prod"))
        );
    }

    /** Empty right of or (disjoint label_replace/and) must keep left fingerprints. */
    public void testPromqlOrWithLabelReplaceRightKeepsTierWhenDisjoint() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-or-with-label-replace-right-keeps-tier-when-disjoint";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "tx", "tx", 10.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "__name__", "rx", "rx", 20.0);
        refresh(index);
        // Destination is a named column beside rest (not necessarily inside the _timeseries blob).
        assertRowsAnyOrder(
            promqlQuery(index, "label_replace(rx, \"tier\", \"x-$1\", \"host\", \"(.*)\")") + " | KEEP result, tier, _timeseries",
            List.of(List.of(20.0, "x-b", "{\"__name__\":\"rx\",\"cluster\":\"prod\",\"host\":\"b\"}"))
        );
        // Different hosts -> or keeps both; right still exposes tier.
        assertRowsAnyOrder(
            promqlQuery(index, "(floor(tx)) or (label_replace(rx, \"tier\", \"x-$1\", \"host\", \"(.*)\"))")
                + " | KEEP result, tier, _timeseries",
            List.of(
                Arrays.asList(10.0, null, "{\"cluster\":\"prod\",\"host\":\"a\"}"),
                Arrays.asList(20.0, "x-b", "{\"__name__\":\"rx\",\"cluster\":\"prod\",\"host\":\"b\"}")
            )
        );
        // Fuzz 050 shape: empty right (label_replace x and-ignoring does not match on tier) must not wipe left labels.
        assertRowsAnyOrder(
            promqlQuery(
                index,
                "(floor(tx)) or (label_replace(rx, \"tier\", \"x-$1\", \"host\", \".+\") " + "and ((rx) and ignoring (host, cluster) (tx)))"
            ) + " | KEEP result, _timeseries",
            List.of(List.of(10.0, "{\"cluster\":\"prod\",\"host\":\"a\"}"))
        );
        // Same with bottomk on the left (fuzz wraps bottomk in math); union must still expose left rest.
        assertRowsAnyOrder(
            promqlQuery(
                index,
                "(bottomk(1, tx)) or (label_replace(rx, \"tier\", \"x-$1\", \"host\", \".+\") "
                    + "and ((rx) and ignoring (host, cluster) (tx)))"
            ) + " | KEEP result, _timeseries",
            List.of(List.of(10.0, "{\"__name__\":\"tx\",\"cluster\":\"prod\",\"host\":\"a\"}"))
        );
    }

    /** or with name-dropping label_replace right keeps both limbs; listener finds _timeseries. */
    public void testPromqlOrWithLabelReplaceIncreaseKeepsBothLimbs() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-or-with-label-replace-increase-keeps-both-limbs";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSampleAt(index, "2024-05-10T00:00:00Z", "cluster", "prod", "host", "a", "__name__", "tx", "tx", 10.0);
        indexPromqlSampleAt(index, PROMQL_QUERY_TIME, "cluster", "prod", "host", "a", "__name__", "tx", "tx", 10.0);
        indexPromqlSampleAt(index, "2024-05-10T00:00:00Z", "cluster", "prod", "host", "b", "__name__", "rx", "rx", 0.0);
        indexPromqlSampleAt(index, PROMQL_QUERY_TIME, "cluster", "prod", "host", "b", "__name__", "rx", "rx", 60.0);
        refresh(index);
        assertRowsAnyOrder(
            promqlQuery(index, "(floor(tx)) or (label_replace(round(increase(rx[5m])), \"tier\", \"x-$1\", \"host\", \"(.*)\"))")
                + " | KEEP result, tier, _timeseries",
            List.of(
                Arrays.asList(10.0, null, "{\"cluster\":\"prod\",\"host\":\"a\"}"),
                Arrays.asList(60.0, "x-b", "{\"cluster\":\"prod\",\"host\":\"b\"}")
            )
        );
    }

    /**
     * or with on/ignoring keeps every left series, several sharing a match signature included, and adds the right series
     * no left series matches on the listed labels, as in Prometheus.
     */
    public void testPromqlOrWithMatching() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-or-with-matching";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "region", "east", "tx", 1.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "region", "east", "tx", 3.0);
        indexPromqlSample(index, "cluster", "prod", "host", "c", "region", "west", "tx", 5.0);
        refresh(index);
        String a = "{\"cluster\":\"prod\",\"host\":\"a\",\"region\":\"east\"}";
        String b = "{\"cluster\":\"prod\",\"host\":\"b\",\"region\":\"east\"}";
        String c = "{\"cluster\":\"prod\",\"host\":\"c\",\"region\":\"west\"}";
        // Each branch of an or gives its series the name of its metric, which the source here stores in none.
        String namedA = "{\"__name__\":\"tx\",\"cluster\":\"prod\",\"host\":\"a\",\"region\":\"east\"}";
        String namedB = "{\"__name__\":\"tx\",\"cluster\":\"prod\",\"host\":\"b\",\"region\":\"east\"}";
        String namedC = "{\"__name__\":\"tx\",\"cluster\":\"prod\",\"host\":\"c\",\"region\":\"west\"}";

        assertRowsAnyOrder(
            promqlQuery(index, "tx{region=\"east\"} or on(region) tx{region=\"west\"}") + " | KEEP result, _timeseries | SORT result",
            List.of(List.of(1.0, namedA), List.of(3.0, namedB), List.of(5.0, namedC))
        );
        // a and b share region east: both stay, and the right operand adds only c.
        assertRowsAnyOrder(
            promqlQuery(index, "tx{region=\"east\"} or on(region) tx") + " | KEEP result, _timeseries | SORT result",
            List.of(List.of(1.0, namedA), List.of(3.0, namedB), List.of(5.0, namedC))
        );
        // b shares cluster and region with a, so only c is added.
        assertRowsAnyOrder(
            promqlQuery(index, "tx{host=\"a\"} or ignoring(host) tx{host=~\"b|c\"}") + " | KEEP result, _timeseries | SORT result",
            List.of(List.of(1.0, namedA), List.of(5.0, namedC))
        );
        assertRowsAnyOrder(
            promqlQuery(index, "tx{host=\"a\"} or ignoring(host, region) tx") + " | KEEP result, _timeseries",
            List.of(List.of(1.0, namedA))
        );
        // on () adds the right operand only at steps where the left one has no series.
        assertRowsAnyOrder(
            promqlQuery(index, "tx{host=\"nope\"} or on() tx{host=\"c\"}") + " | KEEP result, _timeseries",
            List.of(List.of(5.0, namedC))
        );
        assertRowsAnyOrder(
            promqlQuery(index, "tx{host=\"a\"} or on() tx{host=\"c\"}") + " | KEEP result, _timeseries",
            List.of(List.of(1.0, namedA))
        );
        // vector(7) has no region: its signature never matches a series that has one. Its constant holds on its own rows only.
        assertRowsAnyOrder(
            promqlQuery(index, "tx{host=\"a\"} unless on(region) vector(7)") + " | KEEP result, _timeseries",
            List.of(List.of(1.0, a))
        );
        assertRowsAnyOrder(
            promqlQuery(index, "vector(7) or on(region) tx{host=\"c\"}") + " | KEEP result, _timeseries | SORT result",
            List.of(List.of(5.0, namedC), List.of(7.0, "{}"))
        );
    }

    /** unless with empty right keeps left. */
    public void testPromqlUnlessEmptyRightKeepsLeft() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-unless-empty-right-keeps-left";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "rx", "rx", 60.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "__name__", "rx", "rx", 80.0);
        // tx exists but host filter matches nothing -> empty right
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "tx", "tx", 1.0);
        refresh(index);
        List<List<Object>> expected = List.of(
            List.of(60.0, "{\"__name__\":\"rx\",\"cluster\":\"prod\",\"host\":\"a\"}"),
            List.of(80.0, "{\"__name__\":\"rx\",\"cluster\":\"prod\",\"host\":\"b\"}")
        );
        assertRowsAnyOrder(promqlQuery(index, "rx") + " | KEEP result, _timeseries", expected);
        assertRowsAnyOrder(promqlQuery(index, "(rx) unless (tx{host=\"nope\"})") + " | KEEP result, _timeseries", expected);
    }

    /** or ignores __name__: name-keeping left preferred over name-dropping right of the same labels. */
    public void testPromqlOrNameKeepingVsNameDroppingRest() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-or-name-keeping-vs-name-dropping-rest";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "tx", "tx", 10.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "__name__", "tx", "tx", 20.0);
        refresh(index);
        List<List<Object>> leftOnly = List.of(
            List.of(10.0, "{\"__name__\":\"tx\",\"cluster\":\"prod\",\"host\":\"a\"}"),
            List.of(20.0, "{\"__name__\":\"tx\",\"cluster\":\"prod\",\"host\":\"b\"}")
        );
        assertRowsAnyOrder(promqlQuery(index, "(tx) or (ceil(tx))") + " | KEEP result, _timeseries", leftOnly);
        assertRowsAnyOrder(promqlQuery(index, "(tx) or (sum_over_time(tx[1m]))") + " | KEEP result, _timeseries", leftOnly);
        // ceil over the collapsed or drops __name__ from the kept left limb.
        assertRowsAnyOrder(
            promqlQuery(index, "ceil((tx) or (sum_over_time(tx[1m])))") + " | KEEP result, _timeseries",
            List.of(List.of(10.0, "{\"cluster\":\"prod\",\"host\":\"a\"}"), List.of(20.0, "{\"cluster\":\"prod\",\"host\":\"b\"}"))
        );
    }

    /**
     * Matching on __name__ compares the name the series carry, as this index stores it: one metric matches itself, two
     * metrics stay apart although every other label is alike, also where a pattern adds series that store no name. Without the
     * label container functions raw operands stay rejected.
     */
    public void testPromqlMatchingOnMetricName() {
        String index = "promql-matching-on-metric-name";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "rx", "rx", 2.0);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "tx", "tx", 3.0);
        refresh(index);
        if (EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled() == false) {
            var error = expectThrows(Exception.class, () -> run(promqlQuery(index, "tx / on(__name__) rx")));
            assertThat(error.getMessage(), containsString("vector matching requires operands with concrete label sets"));
            return;
        }
        assertRowsAnyOrder(promqlQuery(index, "tx / on(__name__) tx") + " | KEEP result", List.of(List.of(1.0)));
        assertRowsAnyOrder(promqlQuery(index, "tx / on(__name__, host) rx") + " | KEEP result", List.of());
        // A set operator matches on the name too: the series of rx differs from the one of tx in its name alone.
        assertRowsAnyOrder(promqlQuery(index, "tx or on(__name__, host) rx") + " | KEEP result", List.of(List.of(3.0), List.of(2.0)));
        assertRowsAnyOrder(promqlQuery(index, "tx and on(__name__, host) rx") + " | KEEP result", List.of());
        assertRowsAnyOrder(promqlQuery(index, "tx unless on(__name__, host) rx") + " | KEEP result", List.of(List.of(3.0)));

        // A pattern over this index and one that holds each metric as a field: the series of the second store no name, and
        // Prometheus gives them the metric they are read as all the same.
        String fields = index + "-fields";
        assertAcked(
            indicesAdmin().prepareCreate(fields)
                .setSettings(
                    Settings.builder()
                        .put("index.mode", "time_series")
                        .putList("index.routing_path", "cluster", "host")
                        .put("index.time_series.start_time", "2024-05-10T00:00:00Z")
                        .put("index.time_series.end_time", "2024-05-10T01:00:00Z")
                )
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "cluster",
                    "type=keyword,time_series_dimension=true",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "tx",
                    "type=double,time_series_metric=gauge",
                    "rx",
                    "type=double,time_series_metric=gauge"
                )
        );
        indexPromqlSample(fields, "cluster", "prod", "host", "b", "tx", 3.0, "rx", 2.0);
        refresh(fields);
        String both = index + "*";
        assertRowsAnyOrder(promqlQuery(both, "tx / on(__name__, host) rx") + " | KEEP result", List.of());
        assertRowsAnyOrder(promqlQuery(both, "tx / on(__name__, host) tx") + " | KEEP result", List.of(List.of(1.0), List.of(1.0)));
        // group_left (__name__) copies the name of the one side's series, also of one that stores none.
        assertRowsAnyOrder(
            promqlQuery(both, "tx > on(host) group_left(__name__) rx") + " | KEEP result, host, __name__",
            List.of(List.of(3.0, "a", "rx"), List.of(3.0, "b", "rx"))
        );
        // So does a set operator, also over the series that store no name, and each branch of an or of different metrics gives
        // its series the name of its metric, which a match on it compares and a group_left (__name__) copies.
        assertRowsAnyOrder(
            promqlQuery(both, "tx or on(__name__, host) rx") + " | KEEP result",
            List.of(List.of(3.0), List.of(3.0), List.of(2.0), List.of(2.0))
        );
        assertRowsAnyOrder(promqlQuery(both, "tx and on(__name__, host) rx") + " | KEEP result", List.of());
        assertRowsAnyOrder(promqlQuery(both, "tx unless on(__name__, host) rx") + " | KEEP result", List.of(List.of(3.0), List.of(3.0)));
        assertRowsAnyOrder(
            promqlQuery(both, "(tx or on(__name__, host) rx) / on(__name__, host) rx") + " | KEEP result",
            List.of(List.of(1.0), List.of(1.0))
        );
        assertRowsAnyOrder(
            promqlQuery(both, "tx >= on(host) group_left(__name__) (rx{host=\"a\"} or tx{host=\"b\"})") + " | KEEP result, host, __name__",
            List.of(List.of(3.0, "a", "rx"), List.of(3.0, "b", "tx"))
        );
        // A by (__name__) groups by the name the series store, and by the name a branch writes where they store none.
        assertRowsAnyOrder(
            promqlQuery(both, "sum by (__name__) (tx or on(__name__, host) rx)") + " | KEEP result, __name__",
            List.of(List.of(6.0, "tx"), List.of(4.0, "rx"))
        );
    }

    /**
     * A series that stores its own __name__ keeps it in a match, even where the field a selector reads is named otherwise, as
     * two families held in one field are here: each family matches itself on (__name__, cluster), and group_left copies the
     * stored name. The selector's metric only names a series that stores none.
     */
    public void testPromqlMatchingKeepsStoredMetricNames() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-matching-keeps-stored-metric-names";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "m1", "optional", "x", "tx", 2.0);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "m2", "optional", "y", "tx", 4.0);
        refresh(index);
        // A filter comparison keeps the on labels, the stored name among them: each family matches itself.
        assertRowsAnyOrder(
            promqlQuery(index, "tx >= on(__name__, cluster) tx") + " | KEEP result, __name__",
            List.of(List.of(2.0, "m1"), List.of(4.0, "m2"))
        );
        // m2 > m1 keeps m2's series, and group_left (__name__) writes m1's stored name over it.
        assertRowsAnyOrder(
            promqlQuery(index, "tx{optional=\"y\"} > on(cluster, host) group_left(__name__) tx{optional=\"x\"}")
                + " | KEEP result, __name__",
            List.of(List.of(4.0, "m1"))
        );
    }

    /**
     * A Prometheus label value is a string, so a numeric or boolean dimension matches by its text: the label a selector reads
     * from the source, a number there, matches the same label an aggregate groups by, a column, whichever side each is on.
     * The unsigned_long mapper is a plugin this cluster lacks; the label container function tests cover its text.
     */
    public void testPromqlMatchingOnNumericDimensions() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-matching-on-numeric-dimensions";
        List<String> dimensions = List.of("shard", "slot", "ok", "ratio");
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.mode", "time_series")
                        .putList("index.routing_path", "cluster")
                        .put("index.time_series.start_time", "2024-05-10T00:00:00Z")
                        .put("index.time_series.end_time", "2024-05-10T01:00:00Z")
                )
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "cluster",
                    "type=keyword,time_series_dimension=true",
                    "shard",
                    "type=long,time_series_dimension=true",
                    "slot",
                    "type=integer,time_series_dimension=true",
                    "ok",
                    "type=boolean,time_series_dimension=true",
                    "ratio",
                    "type=double,time_series_dimension=true",
                    "tx",
                    "type=double,time_series_metric=gauge",
                    "rx",
                    "type=double,time_series_metric=gauge"
                )
        );
        indexPromqlSample(index, "cluster", "prod", "shard", 1, "slot", 7, "ok", true, "ratio", 1.25, "tx", 3.0, "rx", 2.0);
        indexPromqlSample(index, "cluster", "prod", "shard", 2, "slot", 8, "ok", false, "ratio", -3.5, "tx", 5.0, "rx", 4.0);
        refresh(index);
        for (String dimension : dimensions) {
            for (String expression : List.of(
                "tx / on(" + dimension + ") sum by (" + dimension + ") (rx)",
                "sum by (" + dimension + ") (tx) / on(" + dimension + ") rx",
                "tx / on(" + dimension + ") group_left sum by (" + dimension + ") (rx)"
            )) {
                assertRowsAnyOrder(promqlQuery(index, expression) + " | KEEP result", List.of(List.of(1.5), List.of(1.25)));
            }
        }
    }

    /** unless between operands whose series never share a group keeps the left operand whole, as in Prometheus. */
    public void testPromqlUnlessAcrossLabelSets() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-unless-across-label-sets";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "region", "east", "tx", 1.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "region", "east", "tx", 3.0);
        indexPromqlSample(index, "cluster", "prod", "host", "c", "region", "west", "tx", 5.0);
        refresh(index);

        assertRowsAnyOrder(
            promqlQuery(index, "sum by (host) (tx) unless sum by (region) (tx)") + " | KEEP result, host",
            List.of(List.of(1.0, "a"), List.of(3.0, "b"), List.of(5.0, "c"))
        );
        assertRowsAnyOrder(promqlQuery(index, "sum(tx) unless tx") + " | KEEP result", List.of(List.of(9.0)));
        assertRowsAnyOrder(
            promqlQuery(index, "sum by (region) (tx) unless sum by (region) (tx > 4)") + " | KEEP result, region",
            List.of(List.of(4.0, "east"))
        );
    }

    /**
     * An aggregation over unless reads only the series unless keeps: a group whose every series a right one matches is absent,
     * as in Prometheus, rather than a count of 0 or a sum of nothing.
     */
    public void testPromqlAggregationOverUnlessDropsRemovedGroups() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-aggregation-over-unless";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "region", "east", "tx", 1.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "region", "east", "tx", 3.0);
        indexPromqlSample(index, "cluster", "prod", "host", "c", "region", "west", "tx", 5.0);
        refresh(index);
        String unless = "(tx unless on(region) tx{region=\"east\"})";

        for (String aggregation : List.of("count", "sum", "max", "avg")) {
            double expected = aggregation.equals("count") ? 1.0 : 5.0;
            assertRowsAnyOrder(
                promqlQuery(index, aggregation + " by (region) " + unless) + " | KEEP result, region",
                List.of(List.of(expected, "west"))
            );
        }
        assertRowsAnyOrder(promqlQuery(index, "count(tx unless tx)") + " | KEEP result", List.of());
        assertRowsAnyOrder(promqlQuery(index, "count(" + unless + ")") + " | KEEP result", List.of(List.of(1.0)));
    }

    /** Arithmetic mask with and executes on the typed path. */
    public void testPromqlAndWithArithmeticMask() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-and-with-arithmetic-mask";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "tx", 10.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "tx", 20.0);
        refresh(index);
        assertRowsAnyOrder(
            promqlQuery(index, "((max by (cluster)(tx) * 0 + 1) and ((max by (cluster)(tx) / max by (cluster)(tx)) >= 0.8))")
                + " | KEEP result, cluster",
            List.of(List.of(1.0, "prod"))
        );
    }

    /** Empty left of or must not shadow the raw right limb. */
    public void testPromqlOrAfterEmptyIgnoringArithKeepsRawRightLabels() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-or-after-empty-ignoring-arith-keeps-raw-right-labels";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "rx", "rx", 60.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "__name__", "rx", "rx", 80.0);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "tx", "tx", 10.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "__name__", "tx", "tx", 20.0);
        refresh(index);
        List<List<Object>> expected = List.of(
            List.of(60.0, "{\"__name__\":\"rx\",\"cluster\":\"prod\",\"host\":\"a\"}"),
            List.of(80.0, "{\"__name__\":\"rx\",\"cluster\":\"prod\",\"host\":\"b\"}")
        );
        // Empty selector x ignoring: must be empty, not the right operand. One tx series, as ignoring (host) makes the two
        // a duplicate match group, which fails the query.
        assertRowsAnyOrder(
            promqlQuery(index, "(rx{host=\"nope\"}) * ignoring (host) (tx{host=\"a\"})") + " | KEEP result, _timeseries",
            List.of()
        );
        // Empty rate limb on the left (single tx sample) must not strip labels from the raw right.
        assertRowsAnyOrder(promqlQuery(index, "(rate(tx[1m])) or (rx)") + " | KEEP result, _timeseries", expected);
        // Empty matcher left of or -> raw right with full fingerprints.
        assertRowsAnyOrder(promqlQuery(index, "(rx{host=\"nope\"}) or (rx)") + " | KEEP result, _timeseries", expected);
        // Empty arith/compare left of or -> same (promfuzz-vm 436).
        assertRowsAnyOrder(
            promqlQuery(index, "(((rx{host=\"nope\"}) * ignoring (host) (tx{host=\"a\"})) == (rx)) or (rx)")
                + " | KEEP result, _timeseries",
            expected
        );
    }

    /**
     * A filter comparison against a scalar computed from the source keeps the vector's value, whichever side the scalar is
     * on, as Prometheus does; with bool it keeps every series with 0 or 1.
     */
    public void testPromqlComparisonWithComputedScalarKeepsTheVectorValue() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-comparison-with-computed-scalar-keeps-the-vector-value";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "tx", 1.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "tx", 3.0);
        refresh(index);
        String hostB = "{\"cluster\":\"prod\",\"host\":\"b\"}";

        assertRowsAnyOrder(promqlQuery(index, "tx > scalar(avg(tx))") + " | KEEP result, _timeseries", List.of(List.of(3.0, hostB)));
        assertRowsAnyOrder(promqlQuery(index, "scalar(avg(tx)) < tx") + " | KEEP result, _timeseries", List.of(List.of(3.0, hostB)));
        assertRowsAnyOrder(promqlQuery(index, "tx > bool scalar(avg(tx))") + " | KEEP result", List.of(List.of(0.0), List.of(1.0)));
    }

    /**
     * A comparison with NaN on either side is false, except != which is true, as in Prometheus: a filter drops the series or
     * keeps it with its value, under an aggregation too.
     */
    public void testPromqlComparisonWithNaN() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-comparison-with-nan";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "tx", 1.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "tx", 3.0);
        refresh(index);
        String nan = "((tx - tx) / (tx - tx))";

        assertRowsAnyOrder(promqlQuery(index, nan + " > 0") + " | KEEP result", List.of());
        assertRowsAnyOrder(promqlQuery(index, nan + " != 0") + " | KEEP result", List.of(List.of(Double.NaN), List.of(Double.NaN)));
        assertRowsAnyOrder(promqlQuery(index, "tx > " + nan) + " | KEEP result", List.of());
        assertRowsAnyOrder(promqlQuery(index, "tx != " + nan) + " | KEEP result", List.of(List.of(1.0), List.of(3.0)));
        assertRowsAnyOrder(promqlQuery(index, "count(tx < " + nan + ")") + " | KEEP result", List.of());
        assertRowsAnyOrder(promqlQuery(index, "count(tx != " + nan + ")") + " | KEEP result", List.of(List.of(2.0)));
    }

    /**
     * A filter comparison keeps or drops each series on its own, whatever its consumer groups or matches by: series sharing
     * the labels a by() or an on() reads are compared one by one, not merged first. bool yields 1 or 0 to aggregate.
     */
    public void testPromqlComparisonFiltersEachSeriesUnderGroupingAndMatching() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-comparison-filters-each-series-under-grouping-and-matching";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "region", "east", "tx", 1.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "region", "east", "tx", 3.0);
        indexPromqlSample(index, "cluster", "prod", "host", "c", "region", "west", "tx", 5.0);
        refresh(index);
        String a = "{\"cluster\":\"prod\",\"host\":\"a\",\"region\":\"east\"}";
        String b = "{\"cluster\":\"prod\",\"host\":\"b\",\"region\":\"east\"}";
        String c = "{\"cluster\":\"prod\",\"host\":\"c\",\"region\":\"west\"}";

        assertRowsAnyOrder(
            promqlQuery(index, "sum by (region) (tx > 2)") + " | KEEP result, region",
            List.of(List.of(3.0, "east"), List.of(5.0, "west"))
        );
        assertRowsAnyOrder(
            promqlQuery(index, "sum by (region) (tx > bool 2)") + " | KEEP result, region",
            List.of(List.of(1.0, "east"), List.of(1.0, "west"))
        );
        assertRowsAnyOrder(
            promqlQuery(index, "tx and on(region) (tx > 2)") + " | KEEP result, _timeseries",
            List.of(List.of(1.0, a), List.of(3.0, b), List.of(5.0, c))
        );
        assertRowsAnyOrder(promqlQuery(index, "tx and on(region) (tx > 4)") + " | KEEP result, _timeseries", List.of(List.of(5.0, c)));
        assertRowsAnyOrder(
            promqlQuery(index, "tx unless on(region) (tx > 4)") + " | KEEP result, _timeseries",
            List.of(List.of(1.0, a), List.of(3.0, b))
        );
        assertRowsAnyOrder(promqlQuery(index, "tx unless ignoring(host) (tx > 2)") + " | KEEP result, _timeseries", List.of());
    }

    /** A label named {@code a$b} leaves out a different view than labels {@code a} and {@code b}. */
    public void testPromqlDistinctLabelContainerViewsDoNotCollideOnLabelSeparator() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        String index = "promql-label-views";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "tx", 1.0, "rx", 2.0);
        refresh(index);
        String expression = "label_join(tx, \"a$b\", \"-\", \"host\") or "
            + "label_join(label_join(rx, \"a\", \"-\", \"host\"), \"b\", \"-\", \"host\")";
        assertRowsAnyOrder(promqlQuery(index, expression) + " | KEEP result", List.of(List.of(1.0), List.of(2.0)));
    }

    /** Removing the metric name from the output must not merge histogram families before their quantiles. */
    public void testPromqlHistogramMetricNameIsAnInternalGroupingDependency() {
        String index = "promql-histogram-families";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "m1", "le", "1", "tx", 2.0);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "m1", "le", "+Inf", "tx", 4.0);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "m2", "le", "1", "tx", 6.0);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "m2", "le", "+Inf", "tx", 8.0);
        refresh(index);
        // m1: target count 2 in a bucket of count 2 gives 1. m2: target 4 in a bucket of count 6 gives 2/3.
        assertRowsAnyOrder(
            promqlQuery(index, "histogram_quantile(0.5,sum by(le,__name__,cluster)(tx))") + " | KEEP result",
            List.of(List.of(1.0), List.of(2.0 / 3.0))
        );
    }

    /**
     * Aggregates that group by other labels carry no metric name, in Prometheus and here, whether or not the series below
     * them store one, as these do: __name__ is absent on both sides of the match, which is the one without it, and a group
     * modifier copies nothing for it. An aggregate grouping by the name carries the name of its series, and so does an
     * operand that keeps its labels in a label container, which the label container functions match on.
     */
    public void testPromqlMatchingOnMetricNameBetweenAggregates() {
        String index = "promql-matching-on-metric-name-between-aggregates";
        createOptionalLabelMetricsIndex(index);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "rx", "rx", 60.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "__name__", "rx", "rx", 40.0);
        indexPromqlSample(index, "cluster", "prod", "host", "a", "__name__", "tx", "tx", 15.0);
        indexPromqlSample(index, "cluster", "prod", "host", "b", "__name__", "tx", "tx", 10.0);
        refresh(index);
        for (String list : List.of("host", "__name__, host")) {
            assertRowsAnyOrder(
                promqlQuery(index, "sum by (host) (tx) / on(" + list + ") sum by (host) (rx)") + " | KEEP result, host",
                List.of(List.of(0.25, "a"), List.of(0.25, "b"))
            );
        }
        for (String included : List.of("", "__name__")) {
            assertRowsAnyOrder(
                promqlQuery(index, "sum by (cluster, host) (tx) / on(cluster) group_left(" + included + ") sum by (cluster) (rx)")
                    + " | KEEP result, cluster, host",
                List.of(List.of(0.15, "prod", "a"), List.of(0.1, "prod", "b"))
            );
        }
        if (EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled() == false) {
            return;
        }
        for (String q : List.of(
            "sum by (host) (tx) / on(__name__, host) rx",
            "sum by (__name__, host) (tx) / on(__name__, host) sum by (__name__, host) (rx)"
        )) {
            assertRowsAnyOrder(promqlQuery(index, q) + " | KEEP result", List.of());
        }
        assertRowsAnyOrder(
            promqlQuery(index, "sum by (__name__, host) (tx) / on(__name__, host) sum by (__name__, host) (tx)") + " | KEEP result, host",
            List.of(List.of(1.0, "a"), List.of(1.0, "b"))
        );
        assertRowsAnyOrder(
            promqlQuery(index, "sum by (cluster, host) (tx) * on(cluster) group_left(__name__) sum by (__name__, cluster) (rx)")
                + " | KEEP result, cluster, host",
            List.of(List.of(1500.0, "prod", "a"), List.of(1000.0, "prod", "b"))
        );
    }

    private void createOptionalLabelMetricsIndex(String index) {
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.mode", "time_series")
                        .putList("index.routing_path", "cluster", "host")
                        .put("index.time_series.start_time", "2024-05-10T00:00:00Z")
                        .put("index.time_series.end_time", "2024-05-10T01:00:00Z")
                )
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "cluster",
                    "type=keyword,time_series_dimension=true",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "optional",
                    "type=keyword,time_series_dimension=true",
                    "region",
                    "type=keyword,time_series_dimension=true",
                    "__name__",
                    "type=keyword,time_series_dimension=true",
                    "le",
                    "type=keyword,time_series_dimension=true",
                    "event",
                    "type=keyword",
                    "tx",
                    "type=double,time_series_metric=gauge",
                    "rx",
                    "type=double,time_series_metric=gauge"
                )
        );
        ensureGreen(index);
    }

    private void indexPromqlSample(String index, Object... fields) {
        indexPromqlSampleAt(index, PROMQL_QUERY_TIME, fields);
    }

    private void indexPromqlSampleAt(String index, String timestamp, Object... fields) {
        Object[] source = new Object[fields.length + 2];
        source[0] = "@timestamp";
        source[1] = timestamp;
        System.arraycopy(fields, 0, source, 2, fields.length);
        client().prepareIndex(index).setSource(source).get();
    }

    private static String promqlQuery(String index, String expression) {
        return "PROMQL index="
            + index
            + " start=\""
            + PROMQL_QUERY_TIME
            + "\" end=\""
            + PROMQL_QUERY_TIME
            + "\" step=1m result=("
            + expression
            + ")";
    }

    private void assertRowsAnyOrder(String query, List<List<Object>> expected) {
        try (EsqlQueryResponse response = run(query)) {
            assertThat(EsqlTestUtils.getValuesList(response), containsInAnyOrder(expected.toArray()));
        }
    }

    private void assertPromqlValue(String index, String expression, double expected) {
        try (EsqlQueryResponse response = run(promqlQuery(index, expression) + " | KEEP result")) {
            assertThat(EsqlTestUtils.getValuesList(response), equalTo(List.of(List.of(expected))));
        }
    }

    private void assertPromqlColumns(String index, String expression, String columns, List<List<Object>> expected) {
        try (EsqlQueryResponse response = run(promqlQuery(index, expression) + " | KEEP result, " + columns + " | SORT result")) {
            assertThat(EsqlTestUtils.getValuesList(response), equalTo(expected));
        }
    }

    private static double round(double value) {
        return new BigDecimal(value).setScale(6, RoundingMode.HALF_UP).doubleValue();
    }
}
