/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.Dynamic;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.MappedField;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class IntoDestinationMappingTests extends ESTestCase {

    private static final String BACKING_INDEX = ".ds-logs-ds-2026.01.01-000001";

    public void testConcreteIndex() {
        ProjectMetadata project = project(index("plain", """
            {"properties": {"k": {"type": "keyword"}, "l": {"type": "long"}}}"""));

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(project, "plain");

        assertThat(
            mapping.field("k"),
            equalTo(new MappedField("keyword", Map.of("type", "keyword", "ignore_malformed", false, "coerce", true)))
        );
        assertThat(mapping.field("l").type(), equalTo("long"));
        assertThat(mapping.field("missing"), nullValue());
        assertThat(mapping.dataStream(), equalTo(false));
        assertThat(mapping.dynamicFor("missing"), equalTo(Dynamic.TRUE));
    }

    public void testAliasResolvesToItsWriteIndex() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        builder.put(index("old", "{\"properties\": {\"k\": {\"type\": \"keyword\"}}}").putAlias(aliasTo("both", false)));
        builder.put(index("new", "{\"properties\": {\"k\": {\"type\": \"long\"}}}").putAlias(aliasTo("both", true)));

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(builder.build(), "both");

        assertThat(mapping.field("k").type(), equalTo("long"));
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

        assertThat(mapping.dataStream(), equalTo(true));
        assertThat(mapping.field("@timestamp").type(), equalTo("date"));
        assertThat(mapping.field("msg").type(), equalTo("keyword"));
    }

    public void testDataStreamDueToRollOverDoesNotResolve() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        IndexMetadata backing = index(BACKING_INDEX, "{\"properties\": {\"@timestamp\": {\"type\": \"date\"}}}").build();
        builder.put(backing, false);
        builder.put(
            DataStream.builder(
                "logs-ds",
                DataStream.DataStreamIndices.backingIndicesBuilder(List.of(backing.getIndex())).setRolloverOnWrite(true).build()
            ).build()
        );

        assertThat(IntoDestinationMapping.resolve(builder.build(), "logs-ds"), nullValue());
    }

    public void testAliasOfADataStreamDueToRollOverDoesNotResolve() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        IndexMetadata backing = index(BACKING_INDEX, "{\"properties\": {\"@timestamp\": {\"type\": \"date\"}}}").build();
        builder.put(backing, false);
        builder.put(
            DataStream.builder(
                "logs-ds",
                DataStream.DataStreamIndices.backingIndicesBuilder(List.of(backing.getIndex())).setRolloverOnWrite(true).build()
            ).build()
        );
        builder.put("logs-alias", "logs-ds", true, null);

        assertThat(IntoDestinationMapping.resolve(builder.build(), "logs-alias"), nullValue());
    }

    // Writing to a backing index does not trigger the lazy rollover of its data stream
    public void testBackingIndexOfADataStreamDueToRollOverResolves() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        IndexMetadata backing = index(BACKING_INDEX, "{\"properties\": {\"@timestamp\": {\"type\": \"date\"}}}").build();
        builder.put(backing, false);
        builder.put(
            DataStream.builder(
                "logs-ds",
                DataStream.DataStreamIndices.backingIndicesBuilder(List.of(backing.getIndex())).setRolloverOnWrite(true).build()
            ).build()
        );

        assertThat(IntoDestinationMapping.resolve(builder.build(), BACKING_INDEX).field("@timestamp").type(), equalTo("date"));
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

        assertThat(mapping.field("o.inner.leaf").type(), equalTo("long"));
        assertThat(mapping.field("n.x").type(), equalTo("keyword"));
        assertThat(mapping.field("o"), nullValue());
        assertThat(mapping.isObject("o"), equalTo(true));
        assertThat(mapping.isObject("o.inner"), equalTo(true));
        assertThat(mapping.isObject("n"), equalTo(true));
        assertThat(mapping.isObject("o.inner.leaf"), equalTo(false));
    }

    public void testDateMathName() {
        String resolved = IndexNameExpressionResolver.resolveDateMathExpression("<dated-{now/d}>");
        ProjectMetadata project = project(index(resolved, "{\"properties\": {\"k\": {\"type\": \"ip\"}}}"));

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(project, "<dated-{now/d}>");

        assertThat(mapping.field("k").type(), equalTo("ip"));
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
