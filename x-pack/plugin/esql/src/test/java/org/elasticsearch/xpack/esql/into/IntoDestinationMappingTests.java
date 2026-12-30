/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.ObjectMapper.Dynamic;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.DynamicScope;

import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class IntoDestinationMappingTests extends ESTestCase {

    private static final String BACKING_INDEX = ".ds-logs-ds-2026.01.01-000001";

    public void testConcreteIndex() {
        ProjectMetadata project = project(index("plain", """
            {"properties": {"k": {"type": "keyword"}, "l": {"type": "long"}}}"""));

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(project, "plain");

        assertThat(mapping.isMapped("k"), equalTo(true));
        assertThat(mapping.isMapped("l"), equalTo(true));
        assertThat(mapping.isMapped("missing"), equalTo(false));
        assertThat(mapping.dynamicFor("missing"), equalTo(new DynamicScope("", Dynamic.TRUE)));
    }

    public void testAliasResolvesToItsWriteIndex() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        builder.put(index("old", "{\"properties\": {\"k\": {\"type\": \"keyword\"}}}").putAlias(aliasTo("both", false)));
        builder.put(index("new", "{\"properties\": {\"n\": {\"type\": \"long\"}}}").putAlias(aliasTo("both", true)));

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(builder.build(), "both");

        assertThat(mapping.isMapped("n"), equalTo(true));
        assertThat(mapping.isMapped("k"), equalTo(false));
    }

    public void testAliasWithoutWriteIndexDoesNotResolve() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        builder.put(index("one", "{\"properties\": {\"k\": {\"type\": \"keyword\"}}}").putAlias(aliasTo("many", null)));
        builder.put(index("two", "{\"properties\": {\"k\": {\"type\": \"long\"}}}").putAlias(aliasTo("many", null)));

        assertThat(IntoDestinationMapping.resolve(builder.build(), "many"), nullValue());
    }

    public void testDataStreamResolvesToItsWriteBackingIndex() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        IndexMetadata backing = IndexMetadata.builder(BACKING_INDEX)
            .settings(settings(IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_HIDDEN, true))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping("{\"properties\": {\"@timestamp\": {\"type\": \"date\"}, \"msg\": {\"type\": \"keyword\"}}}")
            .build();
        builder.put(backing, false);
        builder.put(DataStreamTestHelper.newInstance("logs-ds", List.of(backing.getIndex())));

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(builder.build(), "logs-ds");

        assertThat(mapping.isMapped("@timestamp"), equalTo(true));
        assertThat(mapping.isMapped("msg"), equalTo(true));
    }

    public void testNoMatchDoesNotResolve() {
        ProjectMetadata project = project(index("plain", "{\"properties\": {\"k\": {\"type\": \"keyword\"}}}"));

        assertThat(IntoDestinationMapping.resolve(project, "nothing-matches"), nullValue());
    }

    public void testNestedPropertiesAreFlattenedToDottedPaths() {
        ProjectMetadata project = project(index("plain", """
            {"properties": {
              "o": {"properties": {"inner": {"properties": {"leaf": {"type": "long"}}}}},
              "n": {"type": "nested", "properties": {"x": {"type": "keyword"}}}
            }}"""));

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(project, "plain");

        assertThat(mapping.isMapped("o.inner.leaf"), equalTo(true));
        assertThat(mapping.isMapped("n.x"), equalTo(true));
        assertThat(mapping.isObject("o.inner"), equalTo(true));
        assertThat(mapping.isObject("n"), equalTo(true));
        assertThat(mapping.isMapped("o.inner"), equalTo(false));
        assertThat(mapping.isMapped("o.other"), equalTo(false));
    }

    public void testDateMathName() {
        String resolved = IndexNameExpressionResolver.resolveDateMathExpression("<dated-{now/d}>");
        ProjectMetadata project = project(index(resolved, "{\"properties\": {\"k\": {\"type\": \"ip\"}}}"));

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(project, "<dated-{now/d}>");

        assertThat(mapping.isMapped("k"), equalTo(true));
    }

    /** A column below a field of an object-valued type is a key of that field, whichever way the field is reached. */
    public void testColumnsBelowAFieldOfAnObjectValuedTypeAreItsKeys() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {
              "load_time": {"properties": {"p75": {"type": "double"}, "histogram": {"type": "histogram"}}},
              "m": {"type": "aggregate_metric_double", "metrics": ["min", "max"], "default_metric": "max"},
              "e": {"type": "exponential_histogram"}
            }}""");

        assertThat(
            mapping.objectValuedFieldsOf(
                List.of("load_time.p75", "load_time.histogram.values", "load_time.histogram.counts", "m.min", "e.positive.indices")
            ),
            equalTo(new String[] { null, "load_time.histogram", "load_time.histogram", "m", "e" })
        );
    }

    public void testEveryObjectValuedTypeTakesKeys() {
        for (String type : List.of(
            "histogram",
            "exponential_histogram",
            "tdigest",
            "aggregate_metric_double",
            "geo_point",
            "flattened",
            "date_range",
            "double_range",
            "float_range",
            "integer_range",
            "long_range",
            "ip_range"
        )) {
            IntoDestinationMapping mapping = mapping("{\"properties\": {\"f\": {\"type\": \"" + type + "\"}}}");
            assertThat(type, mapping.objectValuedFieldsOf(List.of("f.k")), equalTo(new String[] { "f" }));
        }
    }

    /** A column that is not a key of an object-valued field is written by its own name, as it always was. */
    public void testOtherColumnsAreNotKeys() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {
              "kw": {"type": "keyword"},
              "o": {"properties": {"inner": {"type": "long"}}},
              "n": {"type": "nested", "properties": {"x": {"type": "long"}}},
              "h": {"type": "histogram"}
            }}""");

        assertThat(
            mapping.objectValuedFieldsOf(List.of("kw", "kw.sub", "o.inner", "o.other", "n.x", "unmapped", "unmapped.sub", "h")),
            equalTo(new String[8])
        );
    }

    /** With {@code subobjects: false} a dotted name can be a field of its own, which is then where the column is written. */
    public void testColumnThatIsMappedByItsDottedNameIsNotAKey() {
        IntoDestinationMapping mapping = mapping("""
            {"subobjects": false, "properties": {
              "h": {"type": "histogram"},
              "h.note": {"type": "keyword"},
              "a": {"type": "long"},
              "a.b": {"type": "long"}
            }}""");

        assertThat(
            mapping.objectValuedFieldsOf(List.of("h.note", "h.values", "a", "a.b")),
            equalTo(new String[] { null, "h", null, null })
        );
    }

    /** The object of a column is a column itself when it is selected next to its keys, and then it is what writes them. */
    public void testFieldThatIsAlsoAColumnHasNoKeys() {
        IntoDestinationMapping mapping = mapping("{\"properties\": {\"flattened\": {\"type\": \"flattened\"}}}");

        assertThat(mapping.objectValuedFieldsOf(List.of("flattened", "flattened.a")), equalTo(new String[2]));
        assertThat(mapping.objectValuedFieldsOf(List.of("flattened.a", "flattened.b")), equalTo(new String[] { "flattened", "flattened" }));
    }

    /** A name that has an empty or blank part is not a path of names, so it is left for the destination to refuse. */
    public void testNameWithAnEmptyPartIsNotAKey() {
        IntoDestinationMapping mapping = mapping("{\"properties\": {\"h\": {\"type\": \"histogram\"}}}");

        assertThat(
            mapping.objectValuedFieldsOf(List.of("h.", "h..a", "h. ", "h.a.", "h.a")),
            equalTo(new String[] { null, null, null, null, "h" })
        );
    }

    public void testRuntimeFieldAndWhatIsBelowItAreNotKeys() {
        IntoDestinationMapping mapping = mapping("""
            {"runtime": {"r": {"type": "keyword"}},
             "properties": {"h": {"type": "histogram"}}}""");

        assertThat(mapping.objectValuedFieldsOf(List.of("r", "r.x", "h.x")), equalTo(new String[] { null, null, "h" }));
    }

    private static IntoDestinationMapping mapping(String json) {
        return IntoDestinationMapping.resolve(project(index("m", json)), "m");
    }

    private static ProjectMetadata project(IndexMetadata.Builder index) {
        return ProjectMetadata.builder(randomProjectIdOrDefault()).put(index).build();
    }

    private static IndexMetadata.Builder index(String name, String mapping) {
        return IndexMetadata.builder(name)
            .settings(settings(IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping(mapping);
    }

    private static AliasMetadata aliasTo(String alias, Boolean writeIndex) {
        return AliasMetadata.builder(alias).writeIndex(writeIndex).build();
    }
}
