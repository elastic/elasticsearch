/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.aggregatemetric.AggregateMetricMapperPlugin;
import org.elasticsearch.xpack.analytics.AnalyticsPlugin;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.spatial.SpatialPlugin;
import org.elasticsearch.xpack.unsignedlong.UnsignedLongMapperPlugin;
import org.elasticsearch.xpack.versionfield.VersionFieldPlugin;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;

public class IntoTypesIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE = "types-source";

    /** A field of the source index and of a strict destination, named after its type, and the value of the only document of the source. */
    private record TypeCase(DataType type, Map<String, Object> mapping, String value) {
        TypeCase(DataType type, String value) {
            this(type, type.esType(), value);
        }

        /** A type whose mapping type is not its ES|QL type. */
        TypeCase(DataType type, String mappingType, String value) {
            this(type, Map.of("type", mappingType), value);
        }

        static TypeCase withParameters(DataType type, Map<String, Object> parameters, String value) {
            Map<String, Object> mapping = new LinkedHashMap<>();
            mapping.put("type", type.esType());
            mapping.putAll(parameters);
            return new TypeCase(type, mapping, value);
        }

        String name() {
            return type.esType();
        }

        String mappingJson() {
            try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
                return Strings.toString(builder.map(mapping));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private static final List<TypeCase> TYPES = List.of(
        new TypeCase(DataType.BOOLEAN, "true"),
        new TypeCase(DataType.BYTE, "1"),
        new TypeCase(DataType.SHORT, "2"),
        new TypeCase(DataType.INTEGER, "3"),
        new TypeCase(DataType.LONG, "4"),
        new TypeCase(DataType.UNSIGNED_LONG, "5"),
        new TypeCase(DataType.HALF_FLOAT, "1.5"),
        new TypeCase(DataType.FLOAT, "1.5"),
        new TypeCase(DataType.DOUBLE, "1.5"),
        TypeCase.withParameters(DataType.SCALED_FLOAT, Map.of("scaling_factor", 100), "1.5"),
        new TypeCase(DataType.KEYWORD, "\"hello\""),
        new TypeCase(DataType.TEXT, "\"hello world\""),
        new TypeCase(DataType.DATETIME, "\"2026-01-15T12:34:56.789Z\""),
        new TypeCase(DataType.DATE_NANOS, "\"2026-01-15T12:34:56.789123456Z\""),
        new TypeCase(DataType.DATE_RANGE, "{\"gte\": \"2026-01-15\", \"lte\": \"2026-01-16\"}"),
        new TypeCase(DataType.DOUBLE_RANGE, "{\"gte\": 1.5, \"lte\": 2.5}"),
        new TypeCase(DataType.IP, "\"192.168.1.1\""),
        new TypeCase(DataType.VERSION, "\"1.2.3\""),
        new TypeCase(DataType.GEO_POINT, "\"POINT(1 2)\""),
        new TypeCase(DataType.CARTESIAN_POINT, "point", "\"POINT(1 2)\""),
        new TypeCase(DataType.GEO_SHAPE, "\"POLYGON((0 0, 1 0, 1 1, 0 0))\""),
        new TypeCase(DataType.CARTESIAN_SHAPE, "shape", "\"POLYGON((0 0, 1 0, 1 1, 0 0))\""),
        TypeCase.withParameters(
            DataType.AGGREGATE_METRIC_DOUBLE,
            Map.of("metrics", List.of("min", "max", "sum", "value_count"), "default_metric", "max"),
            "{\"min\": 1.5, \"max\": 2.5, \"sum\": 4.0, \"value_count\": 2}"
        ),
        new TypeCase(DataType.HISTOGRAM, "{\"values\": [0.1, 0.5], \"counts\": [3, 7]}"),
        // The columnar index modes leave a dense_vector unindexed by default, which the batch path does not take
        TypeCase.withParameters(DataType.DENSE_VECTOR, Map.of("dims", 3, "index", true, "similarity", "cosine"), "[0.5, 1.5, 2.5]"),
        new TypeCase(DataType.FLATTENED, "{\"a\": \"b\"}")
    );

    /** The types whose mappers have no batch support yet, so that a columnar index indexes them through the row path. */
    private static final Set<DataType> WITHOUT_BATCH_SUPPORT = EnumSet.of(
        DataType.DATE_RANGE,
        DataType.DOUBLE_RANGE,
        DataType.AGGREGATE_METRIC_DOUBLE,
        DataType.CARTESIAN_POINT,
        DataType.GEO_SHAPE,
        DataType.CARTESIAN_SHAPE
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

    // The first write adds the fields to the mapping, and a batch with fields that the mapping lacks takes the row path, so the second
    // write is the one that runs with the fields mapped.
    public void testColumnarIndexWithDynamicTrueWritesTheSameColumnsTwice() {
        String destination = "types-columnar-dynamic-true";
        assertAcked(
            indicesAdmin().prepareCreate(destination)
                .setSettings(Settings.builder().put("index.mode", "columnar").put("index.number_of_shards", 1))
                .setMapping(mapping("true", List.of()))
        );
        writeColumns(destination, "flattened", "keyword");
        writeColumns(destination, "flattened", "keyword");
    }

    private static String mapping(String dynamic, List<TypeCase> fields) {
        String properties = fields.stream().map(type -> "\"" + type.name() + "\": " + type.mappingJson()).collect(Collectors.joining(", "));
        return Strings.format("{\"dynamic\": \"%s\", \"properties\": {%s}}", dynamic, properties);
    }

    private void assertEveryTypeIsWritten(String indexMode) {
        // Every type is written before the test asserts, so that a failure lists all the types that cannot be written, and not only
        // the first.
        Map<String, String> problems = new LinkedHashMap<>();
        for (TypeCase type : TYPES) {
            if (indexMode.equals("columnar") && WITHOUT_BATCH_SUPPORT.contains(type.type())) {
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

    private void writeAndCheck(TypeCase type, String destination, String indexMode) {
        assertAcked(
            indicesAdmin().prepareCreate(destination)
                .setSettings(Settings.builder().put("index.mode", indexMode).put("index.number_of_shards", 1))
                .setMapping(mapping("strict", List.of(type)))
        );
        writeColumns(destination, type.name());
        refresh(destination);
        if (indexMode.equals("columnar") && type.type() == DataType.GEO_POINT) {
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
