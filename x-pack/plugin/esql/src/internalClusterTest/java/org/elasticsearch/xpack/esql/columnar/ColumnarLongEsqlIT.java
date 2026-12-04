/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.columnar;

import org.apache.lucene.tests.util.LuceneTestCase.SuppressCodecs;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;
import org.elasticsearch.xpack.esql.stats.SearchStats;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;

/**
 * ES|QL over a {@code long} field the ColumNAR codec stores answers what it answers over the same documents in
 * {@code SORTED_NUMERIC} doc values: loading the values, filtering on them and aggregating them.
 */
// The production per-field codec, so the long is a ColumNAR column. ESIntegTestCase otherwise picks a codec that bypasses it.
@SuppressCodecs("*")
public class ColumnarLongEsqlIT extends AbstractEsqlIntegTestCase {

    private static final String WITH_CODEC = "columnar_long";
    private static final String WITHOUT_CODEC = "sorted_numeric_long";

    @Before
    public void requireFeatureFlag() {
        assumeTrue("behind a feature flag", IndexSettings.BINARY_NUMERIC_DOC_VALUES_FEATURE_FLAG.isEnabled());
    }

    @Override
    protected Settings.Builder setRandomIndexSettings(Random random, Settings.Builder builder) {
        return super.setRandomIndexSettings(random, builder).remove(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey());
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    public void testAgreesWithSortedNumeric() {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final String mapping = "{\"properties\":{\"@timestamp\":{\"type\":\"date\"},\"id\":{\"type\":\"keyword\"},"
            + "\"k\":{\"type\":\"keyword\"},\"l\":{\"type\":\"long\",\"index\":"
            + randomBoolean()
            + "}}}";
        for (String index : List.of(WITH_CODEC, WITHOUT_CODEC)) {
            assertAcked(
                prepareCreate(index).setSettings(
                    Settings.builder()
                        .put(IndexSettings.MODE.getKey(), mode.getName())
                        .put(IndexSettings.BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING.getKey(), index.equals(WITH_CODEC))
                        .put("index.number_of_shards", between(1, 3))
                        .put("index.number_of_replicas", 0)
                ).setMapping(mapping)
            );
        }

        final boolean singleValued = randomBoolean();
        final int numDocs = between(1, 500);
        for (int from = 0; from < numDocs;) {
            final int to = Math.min(numDocs, from + between(1, 200));
            final BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            for (int d = from; d < to; d++) {
                final String source = source(d, singleValued);
                for (String index : List.of(WITH_CODEC, WITHOUT_CODEC)) {
                    bulk.add(prepareIndex(index).setId(Integer.toString(d)).setSource(source, XContentType.JSON));
                }
            }
            assertNoFailures(bulk.get());
            from = to;
        }
        if (randomBoolean()) {
            indicesAdmin().prepareForceMerge(WITH_CODEC, WITHOUT_CODEC).setMaxNumSegments(1).get();
            indicesAdmin().prepareRefresh(WITH_CODEC, WITHOUT_CODEC).get();
        }

        final long lower = randomLongBetween(-60, 20);
        final long upper = randomLongBetween(lower, 60);
        assertSameResults(String.format(Locale.ROOT, """
            | WHERE l >= %d AND l < %d
            | STATS s = SUM(l), c = COUNT(l), mn = MIN(l), mx = MAX(l) BY k
            | SORT k
            | LIMIT 100""", lower, upper));
        assertSameResults("""
            | STATS s = SUM(l), c = COUNT(l), mn = MIN(l), mx = MAX(l), n = COUNT(*) BY k
            | SORT k
            | LIMIT 100""");
        assertSameResults("| STATS mn = MIN(l), mx = MAX(l)");
        // Fused into the block loader when the field is single-valued.
        assertSameResults("""
            | STATS c = COUNT(*) BY r = ROUND_TO(l, -40, -10, 0, 10, 40)
            | SORT r
            | LIMIT 100""");
        assertSameResults("| STATS c = COUNT(l)");
        assertSameResults("""
            | KEEP id, l
            | SORT id
            | LIMIT 1000""");
        // Documents holding only nulls have no value, so they are null here, whether or not the filter is pushed down.
        assertSameResults("""
            | WHERE l IS NULL
            | KEEP id
            | SORT id
            | LIMIT 1000""");
        assertSameResults("""
            | WHERE l IS NOT NULL
            | KEEP id
            | SORT id
            | LIMIT 1000""");
        // Multi-value functions take shortcuts on blocks that say their values are sorted, so these catch a block of values in
        // array order that claims to be sorted. MV_COUNT counts no null elements.
        assertSameResults("""
            | EVAL mn = MV_MIN(l), mx = MV_MAX(l), sorted = MV_SORT(l), n = MV_COUNT(l)
            | KEEP id, mn, mx, sorted, n
            | SORT id
            | LIMIT 1000""");
        assertSameResults("""
            | EVAL mn = MV_MIN(l), mx = MV_MAX(l)
            | STATS smn = SUM(mn), smx = SUM(mx) BY k
            | SORT k
            | LIMIT 100""");
    }

    /**
     * {@code SORT @timestamp ASC | LIMIT n} on an index sorted by descending {@code @timestamp} reads only the end of each segment
     * when it can. A {@code long} {@code @timestamp} in binary doc values must work the same as in {@code SORTED_NUMERIC}.
     */
    public void testAscSortOnDescIndexSort() {
        // Not LOGSDB_COLUMNAR, which requires a date @timestamp, and only long fields use binary doc values
        final IndexMode mode = IndexMode.COLUMNAR;
        final boolean binary = randomBoolean();
        assertAcked(
            prepareCreate(WITH_CODEC).setSettings(
                Settings.builder()
                    .put(IndexSettings.MODE.getKey(), mode.getName())
                    .put(IndexSettings.BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING.getKey(), binary)
                    .put("index.number_of_shards", between(1, 3))
                    .put("index.number_of_replicas", 0)
                    .put("index.sort.field", "@timestamp")
                    .put("index.sort.order", "desc")
            ).setMapping("@timestamp", "type=long", "id", "type=integer")
        );

        // A document with a second, larger value is before the end of the segment, but its smaller value can be a top row
        final boolean multiValued = randomBoolean();
        final int numDocs = between(50, 500);
        final List<Long> timestamps = new ArrayList<>();
        for (long t = 0; t < numDocs; t++) {
            timestamps.add(1_000 + t * 10);
        }
        Collections.shuffle(timestamps, random());
        final Map<Integer, Long> minById = new HashMap<>();
        for (int from = 0; from < numDocs;) {
            final int to = Math.min(numDocs, from + between(1, 200));
            final BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            for (int id = from; id < to; id++) {
                final long timestamp = timestamps.get(id);
                final Object value = multiValued && rarely() ? List.of(timestamp, timestamp + 1_000_000) : timestamp;
                bulk.add(prepareIndex(WITH_CODEC).setId(Integer.toString(id)).setSource(Map.of("@timestamp", value, "id", id)));
                minById.put(id, timestamp);
            }
            assertNoFailures(bulk.get());
            from = to;
        }
        if (randomBoolean()) {
            indicesAdmin().prepareForceMerge(WITH_CODEC).setMaxNumSegments(1).get();
            indicesAdmin().prepareRefresh(WITH_CODEC).get();
        }

        final int limit = between(1, 20);
        final List<List<Object>> expected = minById.entrySet()
            .stream()
            .sorted(Map.Entry.comparingByValue())
            .limit(limit)
            .map(e -> List.<Object>of(e.getKey()))
            .toList();
        assertEquals(expected, rows(WITH_CODEC, "| SORT @timestamp ASC | LIMIT " + limit + " | KEEP id"));
    }

    /**
     * The descending index sort puts documents without a {@code @timestamp} last, with the key {@code Long.MIN_VALUE}. A document
     * with the real value {@code Long.MIN_VALUE} ties with them and can be the last document, after the documents without a value.
     * Then the end of the segment does not hold the smallest values.
     */
    public void testAscSortOnDescIndexSortWithMinValue() {
        assertAcked(
            prepareCreate(WITH_CODEC).setSettings(
                Settings.builder()
                    .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                    .put(IndexSettings.BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING.getKey(), randomBoolean())
                    .put("index.number_of_shards", 1)
                    .put("index.number_of_replicas", 0)
                    .put("index.sort.field", "@timestamp")
                    .put("index.sort.order", "desc")
            ).setMapping("@timestamp", "type=long", "id", "type=integer")
        );
        final BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int id = 0; id < 30; id++) {
            bulk.add(prepareIndex(WITH_CODEC).setId(Integer.toString(id)).setSource(Map.of("@timestamp", 1_000L + id, "id", id)));
        }
        for (int id = 30; id < 60; id++) {
            bulk.add(prepareIndex(WITH_CODEC).setId(Integer.toString(id)).setSource(Map.of("id", id)));
        }
        // Indexed last, so it is last of the documents with the same sort key
        bulk.add(prepareIndex(WITH_CODEC).setId("60").setSource(Map.of("@timestamp", Long.MIN_VALUE, "id", 60)));
        assertNoFailures(bulk.get());

        assertEquals(
            List.of(List.of(60), List.of(0), List.of(1), List.of(2), List.of(3)),
            rows(WITH_CODEC, "| SORT @timestamp ASC | LIMIT 5 | KEEP id")
        );
    }

    /** The column's skip index gives the field's exact bounds and whether it's single-valued. */
    public void testSearchStats() throws IOException {
        assertAcked(
            prepareCreate(WITH_CODEC).setSettings(
                Settings.builder()
                    .put(IndexSettings.MODE.getKey(), randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR).getName())
                    .put(IndexSettings.BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING.getKey(), true)
                    .put("index.number_of_shards", 1)
                    .put("index.number_of_replicas", 0)
            ).setMapping("@timestamp", "type=date", "l", "type=long,index=false")
        );
        final List<Long> values = new ArrayList<>();
        for (int segment = between(1, 3); segment > 0; segment--) {
            final BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            for (int doc = between(1, 50); doc > 0; doc--) {
                values.add(randomLongBetween(-100, 100));
                bulk.add(prepareIndex(WITH_CODEC).setSource("@timestamp", "2024-01-01T00:00:00Z", "l", values.getLast()));
            }
            assertNoFailures(bulk.get());
        }
        assertSearchStats(values, true);

        // One document with two values, alone in its segment
        values.addAll(List.of(-200L, 200L));
        prepareIndex(WITH_CODEC).setSource("@timestamp", "2024-01-01T00:00:00Z", "l", List.of(-200L, 200L))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        assertSearchStats(values, false);
    }

    private void assertSearchStats(List<Long> values, boolean singleValued) throws IOException {
        final String node = internalCluster().nodesInclude(WITH_CODEC).iterator().next();
        final IndexService indexService = internalCluster().getInstance(IndicesService.class, node)
            .indexServiceSafe(resolveIndex(WITH_CODEC));
        try (Engine.Searcher searcher = indexService.getShard(0).acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            final SearchExecutionContext context = indexService.newSearchExecutionContext(
                0,
                0,
                searcher,
                () -> 0L,
                null,
                Map.of(),
                null,
                null
            );
            final SearchStats stats = SearchContextStats.fromShards(
                List.of(new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, context, AliasFilter.EMPTY))
            );
            final FieldAttribute.FieldName field = new FieldAttribute.FieldName("l");
            assertEquals(
                new SearchStats.ExactMinMax(true, Collections.min(values), Collections.max(values), DataType.LONG),
                stats.exactMinMax(field)
            );
            assertEquals(singleValued, stats.isSingleValue(field));
        }
    }

    private static String source(int doc, boolean singleValued) {
        final StringBuilder source = new StringBuilder("{\"@timestamp\":\"2024-01-01T00:00:00Z\",\"id\":\"").append(
            String.format(Locale.ROOT, "%05d", doc)
        ).append("\",\"k\":\"k").append(doc % 7).append('"');
        if (rarely()) {
            return source.append('}').toString();
        }
        source.append(",\"l\":");
        if (rarely()) {
            // Nothing but nulls: the document has no value, so l IS NULL, though the field appears in its source.
            source.append(randomFrom("null", "[null]", "[null, null]"));
        } else if (singleValued) {
            source.append(randomLongBetween(-100, 100));
        } else {
            final int count = between(1, 4);
            final List<Long> values = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                values.add(rarely() ? null : randomLongBetween(-100, 100));
            }
            source.append(values);
        }
        return source.append('}').toString();
    }

    private void assertSameResults(String query) {
        assertEquals(query, rows(WITHOUT_CODEC, query), rows(WITH_CODEC, query));
    }

    private List<List<Object>> rows(String index, String query) {
        final List<List<Object>> rows = new ArrayList<>();
        try (EsqlQueryResponse response = run("FROM " + index + "\n" + query)) {
            for (Iterator<Iterator<Object>> it = response.values(); it.hasNext();) {
                final List<Object> row = new ArrayList<>();
                it.next().forEachRemaining(row::add);
                rows.add(row);
            }
        }
        return rows;
    }
}
