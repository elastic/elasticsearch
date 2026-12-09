/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.ShardBatchIndexer;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.mapper.ShardBatchMapper;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.aggregatemetric.AggregateMetricMapperPlugin;
import org.elasticsearch.xpack.analytics.AnalyticsPlugin;
import org.elasticsearch.xpack.spatial.SpatialPlugin;
import org.elasticsearch.xpack.unsignedlong.UnsignedLongMapperPlugin;
import org.elasticsearch.xpack.versionfield.VersionFieldPlugin;
import org.junit.Before;

import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;

/**
 * Writes a column of every ES|QL type that a plain index can hold with {@code INTO}, to destinations of each combination of index mode
 * ({@code standard} and {@code columnar}) and {@code dynamic} setting ({@code true} and {@code strict}). The columns come from a source
 * index, so that the values are the ones ES|QL reads from real fields. Every combination goes through all the types before it asserts,
 * so that a failure lists all the types that cannot be written, and not only the first.
 * <p>
 * A write that works is not enough: a chunk that the mappers cannot take falls back to the row path, which gives the same documents more
 * slowly, so a write to a columnar index must also be indexed by the batch path, without a fallback. A standard index never takes the
 * batch path, but it must not log a fallback either. A column that the mapping does not have always falls back, as the batch mapper cannot
 * add a field, so a {@code dynamic: true} destination is written once to create its mapping, and the write that is checked is the second.
 */
public class IntoTypesIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE = "types-source";

    /** A field of the source index and of a strict destination, named after its type, and the value of the only document of the source. */
    private record TypeCase(String name, String mapping, String value) {}

    private static final List<TypeCase> TYPES = List.of(
        new TypeCase("boolean", "{\"type\": \"boolean\"}", "true"),
        new TypeCase("byte", "{\"type\": \"byte\"}", "1"),
        new TypeCase("short", "{\"type\": \"short\"}", "2"),
        new TypeCase("integer", "{\"type\": \"integer\"}", "3"),
        new TypeCase("long", "{\"type\": \"long\"}", "4"),
        new TypeCase("unsigned_long", "{\"type\": \"unsigned_long\"}", "5"),
        new TypeCase("half_float", "{\"type\": \"half_float\"}", "1.5"),
        new TypeCase("float", "{\"type\": \"float\"}", "1.5"),
        new TypeCase("double", "{\"type\": \"double\"}", "1.5"),
        new TypeCase("scaled_float", "{\"type\": \"scaled_float\", \"scaling_factor\": 100}", "1.5"),
        new TypeCase("keyword", "{\"type\": \"keyword\"}", "\"hello\""),
        new TypeCase("text", "{\"type\": \"text\"}", "\"hello world\""),
        new TypeCase("date", "{\"type\": \"date\"}", "\"2026-01-15T12:34:56.789Z\""),
        new TypeCase("date_nanos", "{\"type\": \"date_nanos\"}", "\"2026-01-15T12:34:56.789123456Z\""),
        new TypeCase("date_range", "{\"type\": \"date_range\"}", "{\"gte\": \"2026-01-15\", \"lte\": \"2026-01-16\"}"),
        new TypeCase("double_range", "{\"type\": \"double_range\"}", "{\"gte\": 1.5, \"lte\": 2.5}"),
        new TypeCase("ip", "{\"type\": \"ip\"}", "\"192.168.1.1\""),
        new TypeCase("version", "{\"type\": \"version\"}", "\"1.2.3\""),
        new TypeCase("geo_point", "{\"type\": \"geo_point\"}", "\"POINT(1 2)\""),
        new TypeCase("point", "{\"type\": \"point\"}", "\"POINT(1 2)\""),
        new TypeCase("geo_shape", "{\"type\": \"geo_shape\"}", "\"POLYGON((0 0, 1 0, 1 1, 0 0))\""),
        new TypeCase("shape", "{\"type\": \"shape\"}", "\"POLYGON((0 0, 1 0, 1 1, 0 0))\""),
        new TypeCase(
            "aggregate_metric_double",
            "{\"type\": \"aggregate_metric_double\", \"metrics\": [\"min\", \"max\", \"sum\", \"value_count\"], "
                + "\"default_metric\": \"max\"}",
            "{\"min\": 1.5, \"max\": 2.5, \"sum\": 4.0, \"value_count\": 2}"
        ),
        new TypeCase("histogram", "{\"type\": \"histogram\"}", "{\"values\": [0.1, 0.5], \"counts\": [3, 7]}"),
        new TypeCase(
            "dense_vector",
            // The columnar index modes leave a dense_vector unindexed by default, which the batch path does not take
            "{\"type\": \"dense_vector\", \"dims\": 3, \"index\": true, \"similarity\": \"cosine\"}",
            "[0.5, 1.5, 2.5]"
        ),
        new TypeCase("flattened", "{\"type\": \"flattened\"}", "{\"a\": \"b\"}")
    );

    /** The types whose mappers have no batch support yet, so that a columnar index indexes them through the row path. */
    private static final Set<String> WITHOUT_BATCH_SUPPORT = Set.of(
        "date_range",
        "double_range",
        "aggregate_metric_double",
        "point",
        "geo_shape",
        "shape"
    );

    @Override
    @SuppressWarnings("unchecked")
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopyNoNullElements(
            super.nodePlugins(),
            SpatialPlugin.class,
            UnsignedLongMapperPlugin.class,
            VersionFieldPlugin.class,
            AggregateMetricMapperPlugin.class,
            AnalyticsPlugin.class,
            MapperExtrasPlugin.class
        );
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            // The setting is rejected while the feature flag is off, which would fail the cluster before the tests can be skipped.
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        return settings.build();
    }

    @Before
    public void createSource() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        assertAcked(
            indicesAdmin().prepareCreate(SOURCE)
                .setSettings(Settings.builder().put("index.number_of_shards", 1))
                .setMapping(mapping("strict", TYPES))
        );
        String document = TYPES.stream()
            .map(type -> "\"" + type.name() + "\": " + type.value())
            .collect(Collectors.joining(", ", "{", "}"));
        client().prepareIndex(SOURCE).setSource(document, XContentType.JSON).get();
        refresh(SOURCE);
    }

    public void testStandardIndexWithDynamicTrue() {
        assertEveryTypeIsWritten("standard", "true");
    }

    public void testStandardIndexWithDynamicStrict() {
        assertEveryTypeIsWritten("standard", "strict");
    }

    public void testColumnarIndexWithDynamicTrue() {
        assertEveryTypeIsWritten("columnar", "true");
    }

    public void testColumnarIndexWithDynamicStrict() {
        assertEveryTypeIsWritten("columnar", "strict");
    }

    private static String mapping(String dynamic, List<TypeCase> fields) {
        String properties = fields.stream().map(type -> "\"" + type.name() + "\": " + type.mapping()).collect(Collectors.joining(", "));
        return Strings.format("{\"dynamic\": \"%s\", \"properties\": {%s}}", dynamic, properties);
    }

    private void assertEveryTypeIsWritten(String indexMode, String dynamic) {
        Map<String, String> problems = new LinkedHashMap<>();
        Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        Level originalLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try {
            for (TypeCase type : TYPES) {
                if (indexMode.equals("columnar") && dynamic.equals("strict") && WITHOUT_BATCH_SUPPORT.contains(type.name())) {
                    // TODO: remove once the mappers of these types support batch indexing,
                    // https://github.com/elastic/elasticsearch/issues/169363
                    continue;
                }
                String destination = "types-" + indexMode + "-" + dynamic + "-" + type.name().replace('_', '-');
                try {
                    writeAndCheck(type, destination, indexMode, dynamic);
                } catch (Exception | AssertionError e) {
                    problems.put(type.name(), e.getClass().getSimpleName() + ": " + e.getMessage());
                }
            }
        } finally {
            Loggers.setLevel(batchLogger, originalLevel);
        }
        assertThat(problems, equalTo(Map.of()));
    }

    private void writeColumn(TypeCase type, String destination) {
        try (EsqlQueryResponse written = run("FROM " + SOURCE + " | KEEP " + type.name() + " | INTO " + destination)) {
            // total, created, updated, version_conflicts, failures, failure_details
            assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(1L, 1L, 0L, 0L, 0L, null))));
        }
    }

    private void writeAndCheck(TypeCase type, String destination, String indexMode, String dynamic) {
        assertAcked(
            indicesAdmin().prepareCreate(destination)
                .setSettings(Settings.builder().put("index.mode", indexMode).put("index.number_of_shards", 1))
                .setMapping(mapping(dynamic, dynamic.equals("strict") ? List.of(type) : List.of()))
        );
        if (dynamic.equals("true")) {
            writeColumn(type, destination);
        }
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
            if (indexMode.equals("columnar")) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "batch indexed on primary",
                        ShardBatchIndexer.class.getName(),
                        Level.TRACE,
                        "batch indexed * operations on primary shard *"
                    )
                );
            }
            // A chunk that the mappers refuse is logged and indexed again by the row path, which hides that the batch path cannot take it.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no batch mapping fallback",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed*"
                )
            );
            writeColumn(type, destination);
            mockLog.assertAllExpectationsMatched();
        }
        refresh(destination);
        List<List<Object>> expected;
        try (EsqlQueryResponse source = run("FROM " + SOURCE + " | KEEP " + type.name())) {
            expected = getValuesList(source);
        }
        if (dynamic.equals("strict")) {
            if (type.name().equals("geo_point")) {
                // A columnar index keeps a geo_point in the 32 bits per coordinate of its doc values, so the point is not exactly the one
                // that was written; the source index reads it back unquantized.
                try (
                    EsqlQueryResponse distance = run(
                        "FROM " + destination + " | EVAL d = ST_DISTANCE(geo_point, TO_GEOPOINT(\"POINT(1 2)\"))"
                    )
                ) {
                    assertThat((Double) getValuesList(distance).getFirst().getLast(), lessThan(1.0));
                }
            } else {
                try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP " + type.name())) {
                    assertThat(getValuesList(readBack), equalTo(expected));
                }
            }
        } else {
            // With dynamic mapping the destination picks the field types, so the column may not exist as such: an object becomes
            // sub-fields.
            try (EsqlQueryResponse count = run("FROM " + destination + " | STATS COUNT(*)")) {
                assertThat(getValuesList(count), equalTo(List.of(List.of(2L))));
            }
        }
    }
}
