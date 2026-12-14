/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NestedScopeAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedField;
import org.elasticsearch.xpack.esql.datasources.DatasetNestedField;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The nested scope {@link AttachDatasetNestedScope} gives a dataset relation. The analyzer removes that scope before the plan
 * leaves it, so these cases apply the rule to a plan the way the analyzer's first batch hands it over: a resolved relation under
 * the parsed commands. The dataset has {@code id}, {@code price}, a list {@code items} whose elements hold {@code sku},
 * {@code qty}, a struct {@code dims} with {@code w}, and a list {@code parts}, a list {@code tags} of {@code label}s, and a list
 * {@code blob} whose elements are not described.
 */
public class AttachDatasetNestedScopeTests extends ESTestCase {
    private static final List<DatasetField> SCHEMA = List.of(
        DatasetField.value("id", KEYWORD, false),
        DatasetField.value("price", DOUBLE, true),
        list(
            "items",
            DatasetField.value("sku", KEYWORD, true),
            DatasetField.value("qty", LONG, true),
            DatasetField.value("dims.w", DOUBLE, true),
            DatasetField.value("parts", UNSUPPORTED, true)
        ),
        list("tags", DatasetField.value("label", KEYWORD, true)),
        list("blob")
    );

    public void testNoNestedCommandAttachesNothing() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        LogicalPlan plan = over(relation, "FROM ds | KEEP * | WHERE price > 1");
        assertThat(new AttachDatasetNestedScope().apply(plan), sameInstance(plan));
    }

    public void testAttachesOnlyTheNamedCollection() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        List<Attribute> scope = scope(attach(relation, "FROM ds | NESTED_EXPAND items"));
        assertThat(
            names(scope),
            contains(
                "$$nested_scope.items",
                "$$nested_scope.items.dims.w",
                "$$nested_scope.items.parts",
                "$$nested_scope.items.qty",
                "$$nested_scope.items.sku"
            )
        );
    }

    /** The relation's own columns stay as they were, with their ids, before the scope. */
    public void testColumnsAreKept() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        ExternalRelation attached = attach(relation, "FROM ds | NESTED_EXPAND items");
        assertThat(attached.output().subList(0, relation.output().size()), equalTo(relation.output()));
    }

    public void testCollection() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        Attribute collection = scope(attach(relation, "FROM ds | NESTED_EXPAND items")).getFirst();
        assertThat(collection, instanceOf(NestedScopeAttribute.class));
        assertTrue(collection.synthetic());
        assertThat(collection.dataType(), equalTo(DataType.SOURCE));
        Attribute items = relation.output().stream().filter(a -> a.name().equals("items")).findFirst().orElseThrow();
        assertThat(NestedField.of(collection), equalTo(new DatasetNestedField(NestedField.Kind.COLLECTION, "items", null, items.id())));
    }

    /** A field of a struct inside the element is named by its dotted path, and a list inside the element is an unsupported value. */
    public void testElementFields() {
        List<Attribute> values = scope(attach(relation(SCHEMA, DeclaredReadSpec.NONE), "FROM ds | NESTED_EXPAND items")).subList(1, 5);
        assertThat(values.stream().map(Attribute::dataType).toList(), contains(DOUBLE, UNSUPPORTED, LONG, KEYWORD));
        assertThat(values.stream().map(Attribute::synthetic).toList(), everyItem(is(true)));
        for (Attribute value : values) {
            assertThat(NestedField.of(value), equalTo(new DatasetNestedField(NestedField.Kind.VALUE, "items", null, null)));
        }
    }

    public void testUndescribedElementsAreAConflict() {
        List<Attribute> scope = scope(attach(relation(SCHEMA, DeclaredReadSpec.NONE), "FROM ds | NESTED_EXPAND blob"));
        assertThat(names(scope), contains("$$nested_scope.blob"));
        assertThat(NestedField.of(scope.getFirst()).conflict(), equalTo(AttachDatasetNestedScope.UNKNOWN_ELEMENTS));
    }

    public void testDeclaredRenameIsAConflict() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.of(Map.of("items", "items_in_file")));
        List<Attribute> scope = scope(attach(relation, "FROM ds | NESTED_EXPAND items"));
        assertThat(NestedField.of(scope.getFirst()).conflict(), equalTo(AttachDatasetNestedScope.RENAMED));
    }

    public void testColumnWithATypeIsNotACollection() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        LogicalPlan plan = over(relation, "FROM ds | NESTED_EXPAND price");
        assertThat(new AttachDatasetNestedScope().apply(plan), sameInstance(plan));
    }

    public void testEveryExpandedCollection() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        List<Attribute> scope = scope(attach(relation, "FROM ds | NESTED_EXPAND items | NESTED_EXPAND tags"));
        assertThat(
            names(scope),
            equalTo(
                List.of(
                    "$$nested_scope.items",
                    "$$nested_scope.items.dims.w",
                    "$$nested_scope.items.parts",
                    "$$nested_scope.items.qty",
                    "$$nested_scope.items.sku",
                    "$$nested_scope.tags",
                    "$$nested_scope.tags.label"
                )
            )
        );
    }

    public void testColumnNamedLikeTheScopeIsRefused() {
        List<DatasetField> schema = new ArrayList<>(SCHEMA);
        schema.add(DatasetField.value("$$nested_scope.x", KEYWORD, true));
        LogicalPlan plan = over(relation(schema, DeclaredReadSpec.NONE), "FROM ds | NESTED_EXPAND items");
        VerificationException e = expectThrows(VerificationException.class, () -> new AttachDatasetNestedScope().apply(plan));
        assertThat(e.getMessage(), containsString("column [$$nested_scope.x] conflicts with the nested scope"));
    }

    /** {@code NESTED_ANY} names the collection, or a field of its elements, as {@code NESTED_EXPAND} does. */
    public void testNestedAnyAttachesTheCollectionItNames() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        for (String query : List.of(
            "FROM ds | WHERE NESTED_ANY(items.sku == \"a\")",
            "FROM ds | WHERE NESTED_ANY(items, items.sku == \"a\")"
        )) {
            assertThat(query, names(scope(attach(relation, query))).getFirst(), equalTo("$$nested_scope.items"));
        }
    }

    /** A name below a list column gives the column its scope, so the command is refused as the same name over an index is. */
    public void testNameBelowTheCollectionAttachesIt() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        assertThat(names(scope(attach(relation, "FROM ds | NESTED_EXPAND items.sku"))).getFirst(), equalTo("$$nested_scope.items"));
        assertThat(scope(attach(relation, "FROM ds | NESTED_EXPAND itemsx")), empty());
    }

    /** A command above a merge reads the merge's columns, so the relations of its branches get no scope from it. */
    public void testCommandAboveAMergeAttachesNothing() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        LogicalPlan plan = new NestedExpand(
            Source.EMPTY,
            new UnionAll(Source.EMPTY, List.of(relation, relation), List.of()),
            new UnresolvedAttribute(Source.EMPTY, "items")
        );
        assertThat(new AttachDatasetNestedScope().apply(plan), sameInstance(plan));
    }

    /** A command above a join reads the rows of its left side, so only that side gets the scope. */
    public void testCommandAboveAJoinAttachesOnlyTheLeftSide() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        LogicalPlan plan = new AttachDatasetNestedScope().apply(over(relation, "FROM ds | LOOKUP JOIN ds ON id | NESTED_EXPAND items"));
        List<ExternalRelation> relations = new ArrayList<>();
        plan.forEachDown(ExternalRelation.class, relations::add);
        assertThat(relations, hasSize(2));
        assertThat(names(scope(relations.get(0))).getFirst(), equalTo("$$nested_scope.items"));
        assertThat(scope(relations.get(1)), empty());
    }

    public void testNoCollectionNoScope() {
        ExternalRelation relation = relation(SCHEMA, DeclaredReadSpec.NONE);
        assertThat(scope(attach(relation, "FROM ds | NESTED_EXPAND nothing")), empty());
        assertThat(NestedField.of(relation.output().getFirst()), nullValue());
    }

    private static DatasetField list(String name, DatasetField... children) {
        Map<String, DatasetField> byName = new HashMap<>();
        for (DatasetField child : children) {
            byName.put(child.name(), child);
        }
        return new DatasetField(name, UNSUPPORTED, true, byName);
    }

    private static ExternalRelation relation(List<DatasetField> schema, DeclaredReadSpec spec) {
        return new ExternalRelation(
            Source.EMPTY,
            "s3://bucket/ds.parquet",
            new SimpleSourceMetadata(schema, "parquet", "s3://bucket/ds.parquet"),
            Analyzer.datasetFieldsAsAttributes(Source.EMPTY, schema),
            FileList.UNRESOLVED,
            Map.of(),
            "ds",
            List.of(),
            spec
        );
    }

    private static LogicalPlan over(ExternalRelation relation, String query) {
        return TEST_PARSER.parseQuery(query).transformUp(UnresolvedRelation.class, r -> relation);
    }

    private static ExternalRelation attach(ExternalRelation relation, String query) {
        List<ExternalRelation> relations = new ArrayList<>();
        new AttachDatasetNestedScope().apply(over(relation, query)).forEachDown(ExternalRelation.class, relations::add);
        assertThat(relations.size(), equalTo(1));
        return relations.getFirst();
    }

    private static List<Attribute> scope(ExternalRelation relation) {
        return relation.output().stream().filter(a -> a.name().startsWith(NestedField.PREFIX)).toList();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }
}
