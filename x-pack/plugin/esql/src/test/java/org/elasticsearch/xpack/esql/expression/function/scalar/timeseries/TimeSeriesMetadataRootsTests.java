/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.timeseries;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.EsField.TimeSeriesFieldType;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexResolution;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.AbstractTimeSeriesMetadataFunction.labelName;
import static org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.AbstractTimeSeriesMetadataFunction.roots;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * The label names the label container functions match keys by: a field's path below the innermost of the label roots holding
 * it, or its full path when none does. Covers the roots built from a mapping and every function over several roots and none.
 */
public class TimeSeriesMetadataRootsTests extends ESTestCase {

    /** An OTel source: two nested passthrough objects, a field below an ordinary object, and the Prometheus labels. */
    private static final String CONTAINER = """
        {"attributes":{"resource":{"attributes":{"service.name":"a"}},"state":"idle"},"host":{"name":"h"},"labels":{"pod":"p"}}""";
    private static final List<String> ROOTS = List.of("attributes", "attributes.resource.attributes", "labels");

    /** The roots are the passthrough objects of the mappings, nested ones included, in name order. */
    public void testRootsOfPassthroughObjects() {
        Map<String, EsField> resource = Map.of("attributes", object("attributes", true, Map.of("service.name", keyword("service.name"))));
        Map<String, EsField> mapping = Map.of(
            "attributes",
            object("attributes", true, Map.of("resource", object("resource", false, resource), "state", keyword("state"))),
            "host",
            object("host", false, Map.of("name", keyword("name"))),
            "labels",
            object("labels", true, Map.of("pod", keyword("pod")))
        );
        assertThat(roots(List.of(IndexResolution.valid(index(mapping)))), equalTo(ROOTS));
        assertThat(roots(List.of(IndexResolution.valid(index(Map.of("host", mapping.get("host")))))), empty());
        assertThat(roots(List.of(IndexResolution.invalid("no such index"))), empty());
    }

    /** A field is named below the innermost root holding it; one below no root keeps its full path. */
    public void testLabelName() {
        assertThat(labelName("labels.pod", ROOTS), equalTo("pod"));
        assertThat(labelName("attributes.state", ROOTS), equalTo("state"));
        assertThat(labelName("attributes.resource.attributes.service.name", ROOTS), equalTo("service.name"));
        assertThat(labelName("host.name", ROOTS), equalTo("host.name"));
        assertThat(labelName("pod", ROOTS), equalTo("pod"));
        assertThat(labelName("labels.pod", List.of()), equalTo("labels.pod"));
    }

    public void testFilterWithSeveralRoots() {
        assertThat(exclude(ROOTS, "service.name", "state"), equalTo("""
            {"host":{"name":"h"},"labels":{"pod":"p"}}"""));
        // Below an ordinary object a field is named by its full path, and below a nested root by its path below that root.
        assertThat(exclude(ROOTS, "name", "resource.attributes.service.name"), equalTo(CONTAINER));
        assertThat(exclude(ROOTS, "host.name"), equalTo("""
            {"attributes":{"resource":{"attributes":{"service.name":"a"}},"state":"idle"},"labels":{"pod":"p"}}"""));
        assertThat(include(ROOTS, "state", "pod"), equalTo("""
            {"attributes":{"state":"idle"},"labels":{"pod":"p"}}"""));
    }

    public void testFilterWithoutRoots() {
        assertThat(exclude(List.of(), "pod", "state"), equalTo(CONTAINER));
        assertThat(exclude(List.of(), "labels.pod", "attributes.state"), equalTo("""
            {"attributes":{"resource":{"attributes":{"service.name":"a"}}},"host":{"name":"h"}}"""));
    }

    public void testPath() {
        assertThat(path(ROOTS, "service.name"), equalTo("a"));
        assertThat(path(ROOTS, "host.name"), equalTo("h"));
        assertThat(path(ROOTS, "name"), nullValue());
        assertThat(path(List.of(), "pod"), nullValue());
        assertThat(path(List.of(), "labels.pod"), equalTo("p"));
        assertThat(path(List.of(), "attributes.resource.attributes.service.name"), equalTo("a"));
    }

    /** A set writes at its path and removes every other field of the label name, which depends on the roots. */
    public void testSet() {
        String container = """
            {"labels":{"pod":"p"},"pod":"x"}""";
        assertThat(set(container, List.of("labels"), "pod", List.of("labels", "pod")), equalTo("""
            {"labels":{"pod":"q"}}"""));
        assertThat(set(container, List.of(), "pod", List.of("pod")), equalTo("""
            {"labels":{"pod":"p"},"pod":"q"}"""));
    }

    private static String exclude(List<String> roots, String... keys) {
        return fold(new TimeSeriesMetadataFilter(Source.EMPTY, literal(CONTAINER), literals(keys), true, roots));
    }

    private static String include(List<String> roots, String... keys) {
        return fold(new TimeSeriesMetadataFilter(Source.EMPTY, literal(CONTAINER), literals(keys), false, roots));
    }

    private static String path(List<String> roots, String key) {
        return fold(new TimeSeriesMetadataPath(Source.EMPTY, literal(CONTAINER), literal(key), roots));
    }

    private static String set(String container, List<String> roots, String key, List<String> path) {
        return fold(new TimeSeriesMetadataSet(Source.EMPTY, literal(container), literal(key), literal("q"), path, roots));
    }

    private static String fold(Expression expression) {
        Object folded = expression.fold(FoldContext.small());
        return folded == null ? null : ((BytesRef) folded).utf8ToString();
    }

    private static List<Expression> literals(String... values) {
        return List.of(values).stream().map(TimeSeriesMetadataRootsTests::literal).toList();
    }

    private static Expression literal(String value) {
        return Literal.keyword(Source.EMPTY, value);
    }

    private static EsField object(String name, boolean passthrough, Map<String, EsField> properties) {
        return new EsField(name, DataType.OBJECT, properties, false, false, TimeSeriesFieldType.NONE, passthrough);
    }

    private static EsField keyword(String name) {
        return new EsField(name, DataType.KEYWORD, Map.of(), true, TimeSeriesFieldType.DIMENSION);
    }

    private static EsIndex index(Map<String, EsField> mapping) {
        return new EsIndex("test", mapping, Map.of(), Map.of(), Map.of());
    }
}
