/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.index;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.TimeSeriesParams;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.session.IndexResolver;

import java.util.List;
import java.util.Map;

import static java.util.Collections.emptySortedSet;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class FieldSemanticsTests extends ESTestCase {

    private static IndexFieldCapabilities caps(
        String name,
        String type,
        boolean dimension,
        TimeSeriesParams.MetricType metricType,
        Map<String, String> meta
    ) {
        return caps(name, type, false, true, true, false, dimension, metricType, meta);
    }

    private static IndexFieldCapabilities caps(
        String name,
        String type,
        boolean metadata,
        boolean searchable,
        boolean aggregatable,
        boolean inference,
        boolean dimension,
        TimeSeriesParams.MetricType metricType,
        Map<String, String> meta
    ) {
        return new IndexFieldCapabilities(
            name,
            type,
            metadata,
            searchable,
            aggregatable,
            inference,
            dimension,
            metricType,
            null,
            meta,
            null,
            0,
            false,
            false,
            false
        );
    }

    private static FieldSemantics of(IndexFieldCapabilities... caps) {
        return FieldSemantics.from(caps[0].name(), List.of(caps));
    }

    public void testDeclaredTimeSeriesRoles() {
        FieldSemantics dimension = of(caps("host", "keyword", true, null, Map.of()));
        assertThat(dimension.role(), equalTo(FieldSemantics.Role.DIMENSION));
        assertThat(dimension.metricType(), nullValue());

        FieldSemantics counter = of(caps("bytes", "long", false, TimeSeriesParams.MetricType.COUNTER, Map.of("unit", "By")));
        assertThat(counter.role(), equalTo(FieldSemantics.Role.METRIC));
        assertThat(counter.metricType(), equalTo("counter"));
        assertThat(counter.units(), contains("By"));
    }

    public void testRolesInferredFromTypes() {
        assertThat(of(caps("@timestamp", "date", false, null, Map.of())).role(), equalTo(FieldSemantics.Role.TIME));
        assertThat(
            "only @timestamp is the time",
            of(caps("created", "date", false, null, Map.of())).role(),
            equalTo(FieldSemantics.Role.ATTRIBUTE)
        );
        assertThat(of(caps("client.ip", "ip", false, null, Map.of())).role(), equalTo(FieldSemantics.Role.ATTRIBUTE));
        assertThat(of(caps("bytes", "long", false, null, Map.of())).role(), equalTo(FieldSemantics.Role.NUMERIC));
        assertThat(of(caps("message", "text", false, null, Map.of())).role(), equalTo(FieldSemantics.Role.TEXT));
        assertThat(of(caps("embedding", "dense_vector", false, null, Map.of())).role(), equalTo(FieldSemantics.Role.VECTOR));
        assertThat(of(caps("shape", "shape", false, null, Map.of())).role(), equalTo(FieldSemantics.Role.OTHER));
        assertThat(
            of(caps("_index", "_index", true, true, true, false, false, null, Map.of())).role(),
            equalTo(FieldSemantics.Role.METADATA)
        );
        assertThat(
            of(caps("body", "semantic_text", false, true, false, true, false, null, Map.of())).role(),
            equalTo(FieldSemantics.Role.SEMANTIC)
        );
    }

    public void testSemanticTextFromTheTypeNameWhenInferenceIsNotReported() {
        assertThat(
            of(caps("body", "semantic_text", false, true, false, false, false, null, Map.of())).role(),
            equalTo(FieldSemantics.Role.SEMANTIC)
        );
    }

    public void testSemanticTextMixedWithText() {
        assertThat(
            of(
                caps("body", "semantic_text", false, true, false, true, false, null, Map.of()),
                caps("body", "text", false, true, false, false, false, null, Map.of())
            ).role(),
            equalTo(FieldSemantics.Role.MIXED)
        );
    }

    public void testAnySemanticOutlivesMixedRoles() {
        IndexFieldCapabilities semantic = caps("body", "semantic_text", false, true, false, true, false, null, Map.of());
        IndexFieldCapabilities text = caps("body", "text", false, null, Map.of());
        IndexFieldCapabilities keyword = caps("body", "keyword", false, null, Map.of());
        assertTrue(of(semantic).anySemantic());
        assertTrue(of(semantic, text).anySemantic());
        assertFalse(of(text, keyword).anySemantic());
        assertTrue(FieldSemantics.merge(of(text, keyword), of(semantic)).anySemantic());
        assertFalse(FieldSemantics.merge(of(text), of(keyword)).anySemantic());
    }

    public void testSemanticInEveryIndexThatMapsTheField() {
        FieldCapabilitiesResponse response = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(
                    indexResponse("one", Map.of("body", caps("body", "semantic_text", false, true, false, true, false, null, Map.of()))),
                    indexResponse("two", Map.of("body", caps("body", "semantic_text", false, true, false, false, false, null, Map.of()))),
                    indexResponse("three", Map.of("other", caps("other", "keyword", false, null, Map.of())))
                )
            )
            .build();
        assertThat(resolve(response, true).get("body").role(), equalTo(FieldSemantics.Role.SEMANTIC));
    }

    public void testDescriptionFromMeta() {
        FieldSemantics field = of(caps("latency", "double", false, null, Map.of("unit", "ms", "description", "Request latency")));
        assertThat(field.units(), contains("ms"));
        assertThat(field.descriptions(), contains("Request latency"));
    }

    public void testMergesAcrossIndices() {
        FieldSemantics agree = of(
            caps("latency", "double", false, TimeSeriesParams.MetricType.GAUGE, Map.of("unit", "ms")),
            caps("latency", "double", false, TimeSeriesParams.MetricType.GAUGE, Map.of("unit", "ms"))
        );
        assertThat(agree.role(), equalTo(FieldSemantics.Role.METRIC));
        assertThat(agree.units(), contains("ms"));

        FieldSemantics units = of(
            caps("latency", "double", false, TimeSeriesParams.MetricType.GAUGE, Map.of("unit", "ms")),
            caps("latency", "double", false, TimeSeriesParams.MetricType.GAUGE, Map.of("unit", "s"))
        );
        assertThat("disagreeing units are all reported", units.units(), contains("ms", "s"));

        FieldSemantics roles = of(
            caps("value", "long", false, TimeSeriesParams.MetricType.COUNTER, Map.of()),
            caps("value", "long", false, null, Map.of())
        );
        assertThat(roles.role(), equalTo(FieldSemantics.Role.MIXED));

        FieldSemantics types = of(
            caps("value", "long", false, TimeSeriesParams.MetricType.COUNTER, Map.of()),
            caps("value", "long", false, TimeSeriesParams.MetricType.GAUGE, Map.of())
        );
        assertThat(types.metricType(), equalTo("mixed"));
    }

    public void testMergesAcrossBranches() {
        FieldSemantics ms = of(caps("latency", "double", false, null, Map.of("unit", "ms", "description", "Latency, in ms")));
        FieldSemantics s = of(caps("latency", "double", false, TimeSeriesParams.MetricType.GAUGE, Map.of("unit", "s")));

        FieldSemantics merged = FieldSemantics.merge(ms, s);
        assertThat(merged.field(), equalTo("latency"));
        assertThat(merged.role(), equalTo(FieldSemantics.Role.MIXED));
        assertThat(merged.metricType(), equalTo("gauge"));
        assertThat(merged.units(), contains("ms", "s"));
        assertThat("a description with a comma stays whole", merged.descriptions(), contains("Latency, in ms"));
        assertThat(FieldSemantics.merge(merged, ms), equalTo(merged));

        FieldSemantics other = of(caps("duration", "double", false, null, Map.of("unit", "ms")));
        assertThat("branches that read different fields have none", FieldSemantics.merge(ms, other), nullValue());
    }

    public void testMergesAcrossBranchesOfOneOrigin() {
        FieldSemantics mapped = of(caps("bytes", "long", false, null, Map.of()));
        FieldSemantics dataset = FieldSemantics.from("bytes", DataType.LONG);
        assertThat(mapped.origin(), equalTo(FieldSemantics.Origin.MAPPED));
        assertThat(dataset.origin(), equalTo(FieldSemantics.Origin.DATASET));
        assertThat("an index field and a dataset column of one name have none", FieldSemantics.merge(mapped, dataset), nullValue());
        assertThat(FieldSemantics.merge(dataset, FieldSemantics.from("bytes", DataType.LONG)), equalTo(dataset));
    }

    /**
     * A dataset column has the role an index field of its type has, since a dataset schema declares no role.
     */
    public void testDatasetColumnHasTheRoleOfAnIndexFieldOfItsType() {
        record Case(String field, String fieldCapsType, DataType type, FieldSemantics.Role role) {}
        for (Case c : List.of(
            new Case("@timestamp", "date", DataType.DATETIME, FieldSemantics.Role.TIME),
            new Case("@timestamp", "date_nanos", DataType.DATE_NANOS, FieldSemantics.Role.TIME),
            new Case("created", "date", DataType.DATETIME, FieldSemantics.Role.ATTRIBUTE),
            new Case("host", "keyword", DataType.KEYWORD, FieldSemantics.Role.ATTRIBUTE),
            new Case("bytes", "long", DataType.LONG, FieldSemantics.Role.NUMERIC),
            new Case("count", "integer", DataType.INTEGER, FieldSemantics.Role.NUMERIC),
            new Case("message", "text", DataType.TEXT, FieldSemantics.Role.TEXT),
            new Case("client.ip", "ip", DataType.IP, FieldSemantics.Role.ATTRIBUTE),
            new Case("ok", "boolean", DataType.BOOLEAN, FieldSemantics.Role.ATTRIBUTE),
            new Case("latency", "double", DataType.DOUBLE, FieldSemantics.Role.NUMERIC)
        )) {
            FieldSemantics mapped = of(caps(c.field(), c.fieldCapsType(), false, null, Map.of()));
            FieldSemantics dataset = FieldSemantics.from(c.field(), c.type());
            assertThat(c.toString(), mapped.role(), equalTo(c.role()));
            assertThat(c.toString(), dataset.role(), equalTo(c.role()));
        }
        assertThat(FieldSemantics.from("x", DataType.UNSUPPORTED).role(), equalTo(FieldSemantics.Role.OTHER));
        assertThat(FieldSemantics.from("x", DataType.NULL).role(), equalTo(FieldSemantics.Role.OTHER));
    }

    /**
     * The other types a dataset schema can hold have the role an index field of their type has, and a non-date
     * {@code @timestamp} is not the time.
     */
    public void testDatasetColumnOfEveryOtherSchemaType() {
        record Case(String field, DataType type, FieldSemantics.Role role) {}
        for (Case c : List.of(
            new Case("created", DataType.DATE_NANOS, FieldSemantics.Role.ATTRIBUTE),
            new Case("small", DataType.SHORT, FieldSemantics.Role.NUMERIC),
            new Case("tiny", DataType.BYTE, FieldSemantics.Role.NUMERIC),
            new Case("ratio", DataType.FLOAT, FieldSemantics.Role.NUMERIC),
            new Case("half", DataType.HALF_FLOAT, FieldSemantics.Role.NUMERIC),
            new Case("big", DataType.UNSIGNED_LONG, FieldSemantics.Role.NUMERIC),
            new Case("release", DataType.VERSION, FieldSemantics.Role.ATTRIBUTE),
            new Case("@timestamp", DataType.LONG, FieldSemantics.Role.NUMERIC),
            new Case("@timestamp", DataType.KEYWORD, FieldSemantics.Role.ATTRIBUTE)
        )) {
            assertThat(c.toString(), FieldSemantics.from(c.field(), c.type()).role(), equalTo(c.role()));
        }
    }

    /**
     * A dataset schema declares nothing but a column's name and type.
     */
    public void testDatasetColumnDeclaresNothingElse() {
        FieldSemantics column = FieldSemantics.from("latency", DataType.DOUBLE);
        assertThat(column.field(), equalTo("latency"));
        assertThat(column.metricType(), nullValue());
        assertThat(column.units(), empty());
        assertThat(column.descriptions(), empty());
        assertThat(column.origin(), equalTo(FieldSemantics.Origin.DATASET));
    }

    public void testMergeKeepsTheOrigin() {
        FieldSemantics ms = of(caps("latency", "double", false, null, Map.of("unit", "ms")));
        FieldSemantics s = of(caps("latency", "double", false, null, Map.of("unit", "s")));
        assertThat(FieldSemantics.merge(ms, s).origin(), equalTo(FieldSemantics.Origin.MAPPED));
        FieldSemantics dataset = FieldSemantics.from("latency", DataType.DOUBLE);
        assertThat(FieldSemantics.merge(dataset, dataset).origin(), equalTo(FieldSemantics.Origin.DATASET));
    }

    public void testOriginLabels() {
        assertThat(FieldSemantics.Origin.MAPPED.label(), equalTo("mapped"));
        assertThat(FieldSemantics.Origin.DATASET.label(), equalTo("dataset"));
    }

    public void testRoleAndOriginAreRequired() {
        expectThrows(
            NullPointerException.class,
            () -> new FieldSemantics("x", null, null, emptySortedSet(), emptySortedSet(), FieldSemantics.Origin.DATASET)
        );
        expectThrows(
            NullPointerException.class,
            () -> new FieldSemantics("x", FieldSemantics.Role.OTHER, null, emptySortedSet(), emptySortedSet(), null)
        );
    }

    public void testOnlyBuiltWhenNeeded() {
        IndexFieldCapabilities bytes = caps("bytes", "long", false, TimeSeriesParams.MetricType.COUNTER, Map.of("unit", "By"));
        FieldCapabilitiesResponse response = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(
                    new FieldCapabilitiesIndexResponse(
                        "idx",
                        "idx",
                        Map.of("bytes", bytes),
                        true,
                        IndexMode.TIME_SERIES,
                        1,
                        0,
                        1L,
                        1L,
                        null
                    )
                )
            )
            .build();
        assertThat(resolve(response, true).get("bytes").metricType(), equalTo("counter"));
        assertThat(resolve(response, false), anEmptyMap());
    }

    private static FieldCapabilitiesIndexResponse indexResponse(String index, Map<String, IndexFieldCapabilities> fields) {
        return new FieldCapabilitiesIndexResponse(index, index, fields, true, IndexMode.STANDARD, 1, 0, 1L, 1L, null);
    }

    private static Map<String, FieldSemantics> resolve(FieldCapabilitiesResponse response, boolean needsFieldSemantics) {
        IndexResolver.FieldsInfo info = new IndexResolver.FieldsInfo(
            response,
            TransportVersion.current(),
            false,
            false,
            false,
            false,
            false,
            needsFieldSemantics,
            false,
            null,
            false
        );
        return IndexResolver.mergedMappings("idx", false, info, false, IndexResolver.DO_NOT_GROUP).get().fieldSemantics();
    }
}
