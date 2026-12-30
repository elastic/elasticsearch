/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchStatusException;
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
import org.elasticsearch.xpack.esql.into.IntoTestTypes.TypeCase;
import org.elasticsearch.xpack.spatial.SpatialPlugin;
import org.elasticsearch.xpack.unsignedlong.UnsignedLongMapperPlugin;
import org.elasticsearch.xpack.versionfield.VersionFieldPlugin;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.into.IntoTestTypes.TYPES;
import static org.elasticsearch.xpack.esql.into.IntoTestTypes.WITHOUT_BATCH_SUPPORT;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;

public class IntoTypesIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE = "types-source";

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
        assertEveryTypeIsWritten("standard", "strict");
    }

    public void testColumnarIndex() {
        assertEveryTypeIsWritten("columnar", "strict");
    }

    public void testStandardIndexWithDynamicTrue() {
        assertEveryTypeIsWritten("standard", "true");
    }

    public void testColumnarIndexWithDynamicTrue() {
        assertEveryTypeIsWritten("columnar", "true");
    }

    // The first write adds the fields to the mapping, so the second write finds them mapped already; both must write the same values.
    public void testColumnarIndexWithDynamicTrueWritesTheSameColumnsTwice() {
        String destination = "types-columnar-dynamic-true";
        assertAcked(
            indicesAdmin().prepareCreate(destination)
                .setSettings(Settings.builder().put("index.mode", "columnar").put("index.number_of_shards", 1))
                .setMapping(mapping("true", List.of()))
        );
        writeColumns(destination, "flattened", "keyword");
        writeColumns(destination, "flattened", "keyword");
        try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP flattened.a, keyword")) {
            assertThat(getValuesList(readBack), equalTo(List.of(List.of("b", "hello"), List.of("b", "hello"))));
        }
    }

    // A dynamic destination takes its mapping from the first point it sees, so both orders must be accepted.
    public void testGeoPointsOfBothCardinalitiesInDynamicDestinations() {
        String source = "geo-mixed";
        assertAcked(indicesAdmin().prepareCreate(source).setMapping("{\"properties\": {\"p\": {\"type\": \"geo_point\"}}}"));
        client().prepareIndex(source).setId("1").setSource("{\"p\": \"POINT(1 2)\"}", XContentType.JSON).get();
        client().prepareIndex(source).setId("2").setSource("{\"p\": [\"POINT(3 4)\", \"POINT(5 6)\"]}", XContentType.JSON).get();
        refresh(source);
        for (String indexMode : List.of("standard", "columnar")) {
            for (String order : List.of("ASC", "DESC")) {
                String destination = "geo-" + indexMode + "-" + order.toLowerCase(Locale.ROOT);
                assertAcked(
                    indicesAdmin().prepareCreate(destination)
                        .setSettings(Settings.builder().put("index.mode", indexMode).put("index.number_of_shards", 1))
                        .setMapping("{\"dynamic\": \"true\"}")
                );
                try (
                    EsqlQueryResponse written = run(
                        "FROM " + source + " METADATA _id | SORT _id " + order + " | LIMIT 10 | KEEP p | INTO " + destination
                    )
                ) {
                    // total, created, updated, version_conflicts, failures, failure_details
                    assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(2L, 2L, 0L, 0L, 0L, null))));
                }
            }
        }
    }

    // As for points: a single range is an object and several are an array of objects, so both orders must be accepted.
    public void testRangesOfBothCardinalitiesInDynamicDestinations() {
        String source = "range-mixed";
        assertAcked(indicesAdmin().prepareCreate(source).setMapping("{\"properties\": {\"r\": {\"type\": \"double_range\"}}}"));
        client().prepareIndex(source).setId("1").setSource("{\"r\": {\"gte\": 1.5, \"lt\": 2.5}}", XContentType.JSON).get();
        client().prepareIndex(source)
            .setId("2")
            .setSource("{\"r\": [{\"gte\": 3.5, \"lt\": 4.5}, {\"gte\": 5.5, \"lt\": 6.5}]}", XContentType.JSON)
            .get();
        refresh(source);
        for (String order : List.of("ASC", "DESC")) {
            String destination = "range-" + order.toLowerCase(Locale.ROOT);
            assertAcked(indicesAdmin().prepareCreate(destination).setMapping("{\"dynamic\": \"true\"}"));
            try (
                EsqlQueryResponse written = run(
                    "FROM " + source + " METADATA _id | SORT _id " + order + " | LIMIT 10 | KEEP r | INTO " + destination
                )
            ) {
                // total, created, updated, version_conflicts, failures, failure_details
                assertThat(order, getValuesList(written), equalTo(List.of(Arrays.asList(2L, 2L, 0L, 0L, 0L, null))));
            }
        }
    }

    // A multi-valued point is written as an array of objects, which a geo_point field has to take as it takes a single point.
    public void testGeoPointsOfBothCardinalitiesInMappedDestinations() {
        String source = "geo-mixed-mapped";
        assertAcked(indicesAdmin().prepareCreate(source).setMapping("{\"properties\": {\"p\": {\"type\": \"geo_point\"}}}"));
        client().prepareIndex(source).setId("1").setSource("{\"p\": \"POINT(1 2)\"}", XContentType.JSON).get();
        client().prepareIndex(source).setId("2").setSource("{\"p\": [\"POINT(3 4)\", \"POINT(5 6)\"]}", XContentType.JSON).get();
        refresh(source);
        for (String indexMode : List.of("standard", "columnar")) {
            String destination = "geo-mapped-" + indexMode;
            assertAcked(
                indicesAdmin().prepareCreate(destination)
                    .setSettings(Settings.builder().put("index.mode", indexMode).put("index.number_of_shards", 1))
                    .setMapping("{\"dynamic\": \"strict\", \"properties\": {\"p\": {\"type\": \"geo_point\"}}}")
            );
            try (EsqlQueryResponse written = run("FROM " + source + " | KEEP p | INTO " + destination)) {
                // total, created, updated, version_conflicts, failures, failure_details
                assertThat(indexMode, getValuesList(written), equalTo(List.of(Arrays.asList(2L, 2L, 0L, 0L, 0L, null))));
            }
            refresh(destination);
            try (EsqlQueryResponse readBack = run("FROM " + destination + " | EVAL points = MV_COUNT(p) | KEEP points | SORT points")) {
                assertThat(indexMode, getValuesList(readBack), equalTo(List.of(List.of(1), List.of(2))));
            }
        }
    }

    /** A field that is mapped without some of the metrics has no values for them, and each row keeps the metrics of its own. */
    public void testAggregateMetricDoubleWithoutAllItsMetrics() {
        String source = "metrics-without-min";
        String mapping = """
            {
              "dynamic": "strict",
              "properties": {
                "k": { "type": "keyword" },
                "m": { "type": "aggregate_metric_double", "metrics": [ "sum", "value_count" ], "default_metric": "sum" }
              }
            }""";
        assertAcked(indicesAdmin().prepareCreate(source).setMapping(mapping));
        for (int i = 1; i <= 5; i++) {
            String document = Strings.format("{\"k\": \"k%d\", \"m\": {\"sum\": %d.5, \"value_count\": %d}}", i, i * 10, i);
            client().prepareIndex(source).setSource(document, XContentType.JSON).get();
        }
        refresh(source);
        String destination = "metrics-without-min-destination";
        assertAcked(
            indicesAdmin().prepareCreate(destination).setSettings(Settings.builder().put("index.number_of_shards", 1)).setMapping(mapping)
        );
        try (EsqlQueryResponse written = run("FROM " + source + " | KEEP k, m | INTO " + destination)) {
            assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(5L, 5L, 0L, 0L, 0L, null))));
        }
        refresh(destination);
        String read = " | SORT k | KEEP k, m";
        try (EsqlQueryResponse expected = run("FROM " + source + read); EsqlQueryResponse readBack = run("FROM " + destination + read)) {
            assertThat(getValuesList(expected).get(4).get(1).toString(), containsString("50.5"));
            assertThat(getValuesList(readBack), equalTo(getValuesList(expected)));
        }
    }

    /**
     * The first write adds the fields to the mapping, as objects for the types that are written as objects, and the same query
     * must then be able to write them again.
     */
    public void testEveryTypeIsWrittenTwiceToADynamicDestination() {
        Map<String, String> problems = new LinkedHashMap<>();
        for (String indexMode : List.of("standard", "columnar")) {
            for (TypeCase type : TYPES) {
                if (indexMode.equals("columnar") && WITHOUT_BATCH_SUPPORT.contains(type.type())) {
                    continue;
                }
                String destination = "types-twice-" + indexMode + "-" + type.name();
                try {
                    assertAcked(
                        indicesAdmin().prepareCreate(destination)
                            .setSettings(Settings.builder().put("index.mode", indexMode).put("index.number_of_shards", 1))
                            .setMapping(mapping("true", List.of()))
                    );
                    writeColumns(destination, type.name());
                    writeColumns(destination, type.name());
                    // There is a destination for each type and mode. All of them open at once, on every node that holds a copy,
                    // can be more files than the test JVM may have open.
                    assertAcked(indicesAdmin().prepareDelete(destination));
                } catch (Exception | AssertionError e) {
                    problems.put(indexMode + " " + type.name(), ExceptionsHelper.stackTrace(e));
                }
            }
        }
        assertThat(problems, equalTo(Map.of()));
    }

    /**
     * A field whose value is an object, such as a histogram, can be built in the query as a column for each of its fields, named by
     * the path of the field and the name of the field of the object. A destination parses each dotted name of a document on its own,
     * so the columns of one field must reach it as one object, or its mapper sees the {@code values} and the {@code counts} of a
     * histogram as two objects that are each missing one of them.
     */
    public void testColumnsOfAnObjectValuedFieldAreWrittenAsOneObject() {
        String mapping = """
            {
              "dynamic": "%s",
              "properties": {
                "load_time": {
                  "properties": {
                    "p75": { "type": "double" },
                    "histogram": { "type": "histogram" }
                  }
                }
              }
            }""";
        String reference = "dotted-histogram-reference";
        assertAcked(indicesAdmin().prepareCreate(reference).setMapping(Strings.format(mapping, "strict")));
        client().prepareIndex(reference).setId("h1").setSource("""
            {"load_time": {"p75": 120.5, "histogram": {"values": [100.0, 200.0, 400.0], "counts": [3, 2, 1]}}}""", XContentType.JSON).get();
        refresh(reference);
        String read = " | KEEP load_time.p75, load_time.histogram";
        try (EsqlQueryResponse expected = run("FROM " + reference + read)) {
            List<List<Object>> expectedValues = getValuesList(expected);
            assertThat(expectedValues.getFirst().getFirst(), equalTo(120.5));
            for (String indexMode : List.of("standard", "columnar")) {
                for (String dynamic : List.of("false", "strict")) {
                    String destination = "dotted-histogram-" + indexMode + "-" + dynamic;
                    assertAcked(
                        indicesAdmin().prepareCreate(destination)
                            .setSettings(Settings.builder().put("index.mode", indexMode).put("index.number_of_shards", 1))
                            .setMapping(Strings.format(mapping, dynamic))
                    );
                    try (EsqlQueryResponse written = run("""
                        ROW `load_time.p75` = 120.5,
                            `load_time.histogram.values` = [100.0, 200.0, 400.0],
                            `load_time.histogram.counts` = [3, 2, 1],
                            _id = "h1"
                        | INTO\s""" + destination + " WITH {\"collisions\": \"replace\"}")) {
                        // total, created, updated, version_conflicts, failures, failure_details
                        assertThat(
                            indexMode + " " + dynamic,
                            getValuesList(written),
                            equalTo(List.of(Arrays.asList(1L, 1L, 0L, 0L, 0L, null)))
                        );
                    }
                    refresh(destination);
                    try (EsqlQueryResponse readBack = run("FROM " + destination + read)) {
                        assertThat(indexMode + " " + dynamic, getValuesList(readBack), equalTo(expectedValues));
                    }
                }
            }
        }
    }

    /** The same for the metrics of an {@code aggregate_metric_double}, which a destination also takes as one object. */
    public void testColumnsOfAnAggregateMetricDoubleAreWrittenAsOneObject() {
        String destination = "dotted-metric-destination";
        assertAcked(indicesAdmin().prepareCreate(destination).setMapping("""
            {
              "dynamic": "strict",
              "properties": {
                "m": { "type": "aggregate_metric_double", "metrics": [ "min", "max" ], "default_metric": "max" }
              }
            }"""));
        try (EsqlQueryResponse written = run("ROW `m.min` = 1.5, `m.max` = 7.5 | INTO " + destination)) {
            // total, created, updated, version_conflicts, failures, failure_details
            assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(1L, 1L, 0L, 0L, 0L, null))));
        }
        refresh(destination);
        try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP m")) {
            String metrics = getValuesList(readBack).getFirst().getFirst().toString();
            assertThat(metrics, containsString("1.5"));
            assertThat(metrics, containsString("7.5"));
        }
    }

    /** Every type whose field takes its value as one object takes it from the columns that are its keys, to any depth. */
    public void testColumnsOfEveryObjectValuedTypeAreWrittenAsOneObject() {
        record Case(String type, String row) {}
        List<Case> cases = List.of(
            new Case("geo_point", "`f.lat` = 2.0, `f.lon` = 1.0"),
            new Case("flattened", "`f.a` = \"x\", `f.b.c` = \"y\""),
            new Case("double_range", "`f.gte` = 1.0, `f.lte` = 2.0"),
            new Case("tdigest", "`f.centroids` = [1.0, 2.0], `f.counts` = [3, 4]"),
            new Case("exponential_histogram", "`f.scale` = 0, `f.positive.indices` = [0, 1], `f.positive.counts` = [1, 1]")
        );
        Map<String, String> problems = new LinkedHashMap<>();
        for (Case c : cases) {
            String destination = "keys-" + c.type().replace('_', '-');
            try {
                assertAcked(
                    indicesAdmin().prepareCreate(destination)
                        .setSettings(Settings.builder().put("index.number_of_shards", 1))
                        .setMapping(Strings.format("{\"dynamic\": \"strict\", \"properties\": {\"f\": {\"type\": \"%s\"}}}", c.type()))
                );
                try (EsqlQueryResponse written = run("ROW " + c.row() + " | INTO " + destination)) {
                    // total, created, updated, version_conflicts, failures, failure_details
                    assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(1L, 1L, 0L, 0L, 0L, null))));
                }
                refresh(destination);
                try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP f")) {
                    assertThat(getValuesList(readBack).getFirst().getFirst(), notNullValue());
                }
            } catch (Exception | AssertionError e) {
                problems.put(c.type(), ExceptionsHelper.stackTrace(e));
            }
        }
        assertThat(problems, equalTo(Map.of()));
    }

    /**
     * With {@code subobjects: false} a dotted name is the name of a field, so a column that is the path of another can be a field of
     * its own, written next to it, and neither is an object with the other in it.
     */
    public void testColumnThatIsTheNameOfAnObjectsPathIsWrittenNextToIt() {
        String destination = "dotted-prefix-destination";
        assertAcked(indicesAdmin().prepareCreate(destination).setMapping("""
            {"subobjects": false, "dynamic": "strict", "properties": {"a": {"type": "long"}, "a.b": {"type": "long"}}}"""));
        try (EsqlQueryResponse written = run("ROW a = 1, `a.b` = 2, _id = \"a1\" | INTO " + destination)) {
            // total, created, updated, version_conflicts, failures, failure_details
            assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(1L, 1L, 0L, 0L, 0L, null))));
        }
        refresh(destination);
        try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP a, `a.b`")) {
            assertThat(getValuesList(readBack), equalTo(List.of(List.of(1L, 2L))));
        }
        // A client that reads the source must find each of them once, not an object and a number under one name
        assertThat(client().prepareGet(destination, "a1").get().getSourceAsMap(), equalTo(Map.of("a", 1, "a.b", 2)));
    }

    /**
     * A dotted name that a {@code subobjects: false} destination maps is written to that field, also when a field of an object-valued
     * type is mapped at the start of the name.
     */
    public void testColumnThatIsMappedByItsDottedNameIsNotWrittenIntoAnObjectValuedField() {
        String destination = "dotted-mapped-destination";
        assertAcked(indicesAdmin().prepareCreate(destination).setMapping("""
            {
              "subobjects": false,
              "dynamic": "strict",
              "properties": { "h": { "type": "histogram" }, "h.note": { "type": "keyword" } }
            }"""));
        try (EsqlQueryResponse written = run("ROW `h.note` = \"x\" | INTO " + destination)) {
            // total, created, updated, version_conflicts, failures, failure_details
            assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(1L, 1L, 0L, 0L, 0L, null))));
        }
        refresh(destination);
        try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP `h.note`")) {
            assertThat(getValuesList(readBack), equalTo(List.of(List.of("x"))));
        }
    }

    /**
     * With {@code subobjects: false} a name below an object-valued field that is not one of its keys is a field of its own, which a
     * dynamic destination adds and another one ignores, while the keys of the field are still written as its object.
     */
    public void testColumnThatIsNotAKeyOfAnObjectValuedFieldIsAFieldOfItsOwn() {
        for (String dynamic : List.of("true", "false")) {
            String destination = "dotted-note-destination-" + dynamic;
            assertAcked(indicesAdmin().prepareCreate(destination).setMapping(Strings.format("""
                {"subobjects": false, "dynamic": "%s", "properties": {"h": {"type": "histogram"}}}""", dynamic)));
            try (EsqlQueryResponse written = run("""
                ROW `h.values` = [1.0, 2.0], `h.counts` = [3, 4], `h.note` = "x"
                | INTO\s""" + destination)) {
                // total, created, updated, version_conflicts, failures, failure_details
                assertThat(dynamic, getValuesList(written), equalTo(List.of(Arrays.asList(1L, 1L, 0L, 0L, 0L, null))));
            }
            refresh(destination);
            try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP h")) {
                assertThat(dynamic, getValuesList(readBack).getFirst().getFirst(), notNullValue());
            }
            if (dynamic.equals("true")) {
                try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP `h.note`")) {
                    assertThat(getValuesList(readBack), equalTo(List.of(List.of("x"))));
                }
            }
        }
    }

    /** A field of an object-valued type and one of its keys, both read from the source, are two columns that are written as they are. */
    public void testObjectValuedColumnAndOneOfItsKeysAreBothWritten() {
        String destination = "dotted-flattened-destination";
        assertAcked(indicesAdmin().prepareCreate(destination).setMapping("""
            {"dynamic": "strict", "properties": {"flattened": {"type": "flattened"}}}"""));
        writeColumns(destination, "flattened", "flattened.a");
        refresh(destination);
        try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP flattened.a")) {
            assertThat(getValuesList(readBack).size(), equalTo(1));
        }
    }

    /**
     * A point is written as its {@code lat} and {@code lon}. An object that does not map them and is strict is not checked for them
     * when the query is planned: it refuses the rows when they are written.
     */
    public void testPointIntoAStrictObjectWithoutItsFieldsIsRefusedByTheDestination() {
        String destination = "geo-strict-object";
        assertAcked(indicesAdmin().prepareCreate(destination).setMapping("""
            {"dynamic": "strict", "properties": {"geo_point": {"properties": {"x": {"type": "keyword"}}}}}"""));
        String refusal = "mapping set to strict, dynamic introduction of [lat] within [geo_point] is not allowed";
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> run("FROM " + SOURCE + " | KEEP geo_point | INTO " + destination).close()
        );
        assertThat(e.getMessage(), containsString(refusal));
        try (
            EsqlQueryResponse written = run("FROM " + SOURCE + " | KEEP geo_point | INTO " + destination + " WITH {\"keep_going\": true}")
        ) {
            // total, created, updated, version_conflicts, failures, failure_details
            List<Object> stats = getValuesList(written).getFirst();
            assertThat(stats.subList(0, 5), equalTo(List.of(1L, 0L, 0L, 0L, 1L)));
            assertThat(stats.get(5).toString(), containsString(refusal));
        }
    }

    private static String mappingJson(TypeCase type) {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            return Strings.toString(builder.map(type.mapping()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String mapping(String dynamic, List<TypeCase> fields) {
        String properties = fields.stream().map(type -> "\"" + type.name() + "\": " + mappingJson(type)).collect(Collectors.joining(", "));
        return Strings.format("{\"dynamic\": \"%s\", \"properties\": {%s}}", dynamic, properties);
    }

    private void assertEveryTypeIsWritten(String indexMode, String dynamic) {
        // Every type is written before the test asserts, so that a failure lists all the types that cannot be written, and not only
        // the first.
        Map<String, String> problems = new LinkedHashMap<>();
        for (TypeCase type : TYPES) {
            if (indexMode.equals("columnar") && WITHOUT_BATCH_SUPPORT.contains(type.type())) {
                continue;
            }
            try {
                String destination = "types-" + indexMode + "-" + dynamic + "-" + type.name();
                writeAndCheck(type, destination, indexMode, dynamic);
                // Like in testEveryTypeIsWrittenTwiceToADynamicDestination, the destinations are not all left open
                assertAcked(indicesAdmin().prepareDelete(destination));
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

    private void writeAndCheck(TypeCase type, String destination, String indexMode, String dynamic) {
        assertAcked(
            indicesAdmin().prepareCreate(destination)
                .setSettings(Settings.builder().put("index.mode", indexMode).put("index.number_of_shards", 1))
                .setMapping(mapping(dynamic, dynamic.equals("strict") ? List.of(type) : List.of()))
        );
        writeColumns(destination, type.name());
        refresh(destination);
        if (dynamic.equals("true")) {
            // The mapping is inferred from the value, so it need not be the type of the source field; the value must only be there.
            try (EsqlQueryResponse readBack = run("FROM " + destination + " | KEEP " + type.name() + "*")) {
                assertThat(getValuesList(readBack).getFirst().stream().anyMatch(Objects::nonNull), equalTo(true));
            }
            return;
        }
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
