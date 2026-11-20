/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.ComponentTemplate;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.Dynamic;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.MappedField;

import java.io.IOException;
import java.io.UncheckedIOException;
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

        assertThat(mapping.field("k"), equalTo(new MappedField("keyword", Map.of("type", "keyword"))));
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

    public void testMissingNameUsesComposableTemplateWithComponentsInOrder() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        builder.put("first", component("""
            {"dynamic": "false", "properties": {"a": {"type": "keyword"}, "b": {"type": "keyword"}, "c": {"type": "keyword"}}}"""));
        builder.put("second", component("""
            {"properties": {"b": {"type": "long"}, "c": {"type": "long"}}}"""));
        builder.put(
            "tmpl",
            ComposableIndexTemplate.builder()
                .indexPatterns(List.of("logs-*"))
                .componentTemplates(List.of("first", "second"))
                .template(Template.builder().mappings(compressed("{\"dynamic\": \"strict\", \"properties\": {\"c\": {\"type\": \"ip\"}}}")))
                .build()
        );

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(builder.build(), "logs-new");

        assertThat(mapping.field("a").type(), equalTo("keyword"));
        assertThat(mapping.field("b").type(), equalTo("long"));
        assertThat(mapping.field("c").type(), equalTo("ip"));
        assertThat(mapping.dynamicFor("unknown"), equalTo(Dynamic.STRICT));
        assertThat(mapping.dataStream(), equalTo(false));
    }

    public void testComponentTemplatesMergeObjectProperties() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        builder.put("first", component("""
            {"properties": {"o": {"properties": {"a": {"type": "keyword"}}}}}"""));
        builder.put("second", component("""
            {"properties": {"o": {"dynamic": "strict", "properties": {"b": {"type": "long"}}}}}"""));
        builder.put(
            "tmpl",
            ComposableIndexTemplate.builder().indexPatterns(List.of("logs-*")).componentTemplates(List.of("first", "second")).build()
        );

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(builder.build(), "logs-new");

        assertThat(mapping.field("o.a").type(), equalTo("keyword"));
        assertThat(mapping.field("o.b").type(), equalTo("long"));
        assertThat(mapping.dynamicFor("o.c"), equalTo(Dynamic.STRICT));
    }

    public void testDataStreamTemplateAddsTimestamp() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        builder.put(
            "ds-tmpl",
            ComposableIndexTemplate.builder()
                .indexPatterns(List.of("auto-ds-*"))
                .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                .template(Template.builder().mappings(compressed("{\"properties\": {\"msg\": {\"type\": \"keyword\"}}}")))
                .build()
        );

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(builder.build(), "auto-ds-new");

        assertThat(mapping.dataStream(), equalTo(true));
        assertThat(mapping.field("@timestamp").type(), equalTo("date"));
        assertThat(mapping.field("msg").type(), equalTo("keyword"));
    }

    public void testDataStreamTemplateKeepsItsOwnTimestamp() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        builder.put(
            "ds-tmpl",
            ComposableIndexTemplate.builder()
                .indexPatterns(List.of("auto-ds-*"))
                .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                .template(Template.builder().mappings(compressed("{\"properties\": {\"@timestamp\": {\"type\": \"date_nanos\"}}}")))
                .build()
        );

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(builder.build(), "auto-ds-new");

        assertThat(mapping.field("@timestamp").type(), equalTo("date_nanos"));
    }

    public void testMissingNameUsesLegacyTemplatesByOrder() throws IOException {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        builder.put(
            IndexTemplateMetadata.builder("low")
                .patterns(List.of("legacy-*"))
                .order(1)
                .putMapping("_doc", "{\"_doc\": {\"properties\": {\"a\": {\"type\": \"keyword\"}, \"b\": {\"type\": \"keyword\"}}}}")
        );
        builder.put(
            IndexTemplateMetadata.builder("high")
                .patterns(List.of("legacy-n*"))
                .order(2)
                .putMapping("_doc", "{\"_doc\": {\"dynamic\": \"strict\", \"properties\": {\"b\": {\"type\": \"long\"}}}}")
        );

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(builder.build(), "legacy-new");

        assertThat(mapping.field("a").type(), equalTo("keyword"));
        assertThat(mapping.field("b").type(), equalTo("long"));
        assertThat(mapping.dynamicFor("c"), equalTo(Dynamic.STRICT));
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

    public void testDynamicIsInheritedAndOverriddenPerObject() {
        ProjectMetadata project = project(index("plain", """
            {"dynamic": "strict", "properties": {
              "inherits": {"properties": {"deeper": {"properties": {"x": {"type": "keyword"}}}}},
              "loose": {"dynamic": false, "properties": {"strict_again": {"dynamic": "strict", "properties": {}}}},
              "rt": {"dynamic": "runtime", "properties": {}},
              "on": {"dynamic": "true", "properties": {}}
            }}"""));

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(project, "plain");

        assertThat(mapping.dynamicFor("top"), equalTo(Dynamic.STRICT));
        assertThat(mapping.dynamicFor("inherits.deeper.y"), equalTo(Dynamic.STRICT));
        assertThat(mapping.dynamicFor("loose.y"), equalTo(Dynamic.FALSE));
        assertThat(mapping.dynamicFor("loose.new_object.y"), equalTo(Dynamic.FALSE));
        assertThat(mapping.dynamicFor("loose.strict_again.y"), equalTo(Dynamic.STRICT));
        assertThat(mapping.dynamicFor("rt.y"), equalTo(Dynamic.RUNTIME));
        assertThat(mapping.dynamicFor("on.y"), equalTo(Dynamic.TRUE));
    }

    public void testMultiFieldsAreKnownButNotFields() {
        ProjectMetadata project = project(index("plain", """
            {"properties": {"t": {"type": "text", "fields": {"keyword": {"type": "keyword"}, "raw": {"type": "keyword"}}}}}"""));

        IntoDestinationMapping mapping = IntoDestinationMapping.resolve(project, "plain");

        assertThat(mapping.field("t").type(), equalTo("text"));
        assertThat(mapping.field("t.keyword"), nullValue());
        assertThat(mapping.isMultiField("t.keyword"), equalTo(true));
        assertThat(mapping.isMultiField("t.raw"), equalTo(true));
        assertThat(mapping.isMultiField("t"), equalTo(false));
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

    private static ComponentTemplate component(String mapping) {
        return new ComponentTemplate(Template.builder().mappings(compressed(mapping)).build(), null, null);
    }

    private static CompressedXContent compressed(String json) {
        try {
            return new CompressedXContent(json);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
