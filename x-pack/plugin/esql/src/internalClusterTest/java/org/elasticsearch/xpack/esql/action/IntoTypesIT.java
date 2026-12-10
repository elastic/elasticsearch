/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.ShardBatchIndexer;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.mapper.ShardBatchMapper;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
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

// The batch indexer traces the batches that it indexes, which is how the tests below see that a write took the batch path.
@TestLogging(value = "org.elasticsearch.action.bulk.ShardBatchIndexer:TRACE", reason = "asserts that a write is indexed by the batch path")
public class IntoTypesIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE = "types-source";

    /** A field of the source index and of a strict destination, named after its type, and the value of the only document of the source. */
    private record TypeCase(String name, String mapping, String value) {
        TypeCase(String name, String value) {
            this(name, "{\"type\": \"" + name + "\"}", value);
        }

        /** A type whose mapping has more parameters than its type. */
        static TypeCase withParameters(String name, String parameters, String value) {
            return new TypeCase(name, "{\"type\": \"" + name + "\", " + parameters + "}", value);
        }
    }

    private static final List<TypeCase> TYPES = List.of(
        new TypeCase("boolean", "true"),
        new TypeCase("byte", "1"),
        new TypeCase("short", "2"),
        new TypeCase("integer", "3"),
        new TypeCase("long", "4"),
        new TypeCase("unsigned_long", "5"),
        new TypeCase("half_float", "1.5"),
        new TypeCase("float", "1.5"),
        new TypeCase("double", "1.5"),
        TypeCase.withParameters("scaled_float", "\"scaling_factor\": 100", "1.5"),
        new TypeCase("keyword", "\"hello\""),
        new TypeCase("text", "\"hello world\""),
        new TypeCase("date", "\"2026-01-15T12:34:56.789Z\""),
        new TypeCase("date_nanos", "\"2026-01-15T12:34:56.789123456Z\""),
        new TypeCase("date_range", "{\"gte\": \"2026-01-15\", \"lte\": \"2026-01-16\"}"),
        new TypeCase("double_range", "{\"gte\": 1.5, \"lte\": 2.5}"),
        new TypeCase("ip", "\"192.168.1.1\""),
        new TypeCase("version", "\"1.2.3\""),
        new TypeCase("geo_point", "\"POINT(1 2)\""),
        new TypeCase("point", "\"POINT(1 2)\""),
        new TypeCase("geo_shape", "\"POLYGON((0 0, 1 0, 1 1, 0 0))\""),
        new TypeCase("shape", "\"POLYGON((0 0, 1 0, 1 1, 0 0))\""),
        TypeCase.withParameters("aggregate_metric_double", """
            "metrics": ["min", "max", "sum", "value_count"], "default_metric": "max"\
            """, "{\"min\": 1.5, \"max\": 2.5, \"sum\": 4.0, \"value_count\": 2}"),
        new TypeCase("histogram", "{\"values\": [0.1, 0.5], \"counts\": [3, 7]}"),
        // The columnar index modes leave a dense_vector unindexed by default, which the batch path does not take
        TypeCase.withParameters("dense_vector", "\"dims\": 3, \"index\": true, \"similarity\": \"cosine\"", "[0.5, 1.5, 2.5]"),
        new TypeCase("flattened", "{\"a\": \"b\"}")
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

    /** What ES|QL reads from each field of the only document of the source, by the name of the field. */
    private final Map<String, Object> sourceValues = new LinkedHashMap<>();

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
        String names = TYPES.stream().map(TypeCase::name).collect(Collectors.joining(", "));
        try (EsqlQueryResponse source = run("FROM " + SOURCE + " | KEEP " + names)) {
            List<Object> values = getValuesList(source).getFirst();
            for (int i = 0; i < TYPES.size(); i++) {
                sourceValues.put(TYPES.get(i).name(), values.get(i));
            }
        }
    }

    public void testStandardIndex() {
        assertEveryTypeIsWritten("standard");
    }

    public void testColumnarIndex() {
        assertEveryTypeIsWritten("columnar");
    }

    // A column that the mapping does not have always falls back to the row path the first time, as the batch mapper cannot add a field,
    // so the second write is the one that is checked.
    public void testColumnarIndexWithDynamicTrueIndexesAMappedObjectAndScalarOnTheBatchPath() {
        String destination = "types-columnar-dynamic-true";
        assertAcked(
            indicesAdmin().prepareCreate(destination)
                .setSettings(Settings.builder().put("index.mode", "columnar").put("index.number_of_shards", 1))
                .setMapping(mapping("true", List.of()))
        );
        writeColumns(destination, "flattened", "keyword");
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
            expectBatchPath(mockLog);
            writeColumns(destination, "flattened", "keyword");
            mockLog.assertAllExpectationsMatched();
        }
        refresh(destination);
        try (EsqlQueryResponse count = run("FROM " + destination + " | STATS COUNT(*)")) {
            assertThat(getValuesList(count), equalTo(List.of(List.of(2L))));
        }
    }

    private static String mapping(String dynamic, List<TypeCase> fields) {
        String properties = fields.stream().map(type -> "\"" + type.name() + "\": " + type.mapping()).collect(Collectors.joining(", "));
        return Strings.format("{\"dynamic\": \"%s\", \"properties\": {%s}}", dynamic, properties);
    }

    private void assertEveryTypeIsWritten(String indexMode) {
        // Every type is written before the test asserts, so that a failure lists all the types that cannot be written, and not only
        // the first.
        Map<String, String> problems = new LinkedHashMap<>();
        for (TypeCase type : TYPES) {
            if (indexMode.equals("columnar") && WITHOUT_BATCH_SUPPORT.contains(type.name())) {
                // TODO: remove once the mappers of these types support batch indexing,
                // https://github.com/elastic/elasticsearch/issues/169363
                continue;
            }
            try {
                writeAndCheck(type, "types-" + indexMode + "-" + type.name(), indexMode);
            } catch (Exception | AssertionError e) {
                problems.put(type.name(), ExceptionsHelper.stackTrace(e));
            }
        }
        assertThat(problems, equalTo(Map.of()));
    }

    private void writeColumns(String destination, String... names) {
        try (EsqlQueryResponse written = run("FROM " + SOURCE + " | KEEP " + String.join(", ", names) + " | INTO " + destination)) {
            // total, created, updated, version_conflicts, failures, failure_details
            assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(1L, 1L, 0L, 0L, 0L, null))));
        }
    }

    private static void expectBatchPath(MockLog mockLog) {
        mockLog.addExpectation(
            new MockLog.SeenEventExpectation(
                "batch indexed on primary",
                ShardBatchIndexer.class.getName(),
                Level.TRACE,
                "batch indexed * operations on primary shard *"
            )
        );
        // A chunk that the mappers refuse is logged and indexed again by the row path, which hides that the batch path cannot take it.
        mockLog.addExpectation(
            new MockLog.UnseenEventExpectation(
                "no batch mapping fallback",
                ShardBatchMapper.class.getName(),
                Level.WARN,
                "columnar batch mapping failed*"
            )
        );
    }

    private void writeAndCheck(TypeCase type, String destination, String indexMode) {
        assertAcked(
            indicesAdmin().prepareCreate(destination)
                .setSettings(Settings.builder().put("index.mode", indexMode).put("index.number_of_shards", 1))
                .setMapping(mapping("strict", List.of(type)))
        );
        if (indexMode.equals("columnar")) {
            try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
                expectBatchPath(mockLog);
                writeColumns(destination, type.name());
                mockLog.assertAllExpectationsMatched();
            }
        } else {
            writeColumns(destination, type.name());
        }
        refresh(destination);
        if (indexMode.equals("columnar") && type.name().equals("geo_point")) {
            // A columnar index keeps a geo_point in the 32 bits per coordinate of its doc values, so the point is not exactly the one
            // that was written; the source index reads it back unquantized.
            try (
                EsqlQueryResponse distance = run(
                    "FROM " + destination + " | EVAL d = ST_DISTANCE(geo_point, TO_GEOPOINT(\"POINT(1 2)\")) | KEEP d"
                )
            ) {
                assertThat((Double) getValuesList(distance).getFirst().getFirst(), lessThan(1.0));
            }
        } else {
            try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP " + type.name())) {
                assertThat(getValuesList(readBack), equalTo(List.of(List.of(sourceValues.get(type.name())))));
            }
        }
    }
}
