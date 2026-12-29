/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.AbstractNodeTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.expression.function.ReferenceAttributeTestUtils.randomReferenceAttribute;
import static org.elasticsearch.xpack.esql.plan.AbstractNodeSerializationTests.randomSource;
import static org.hamcrest.Matchers.equalTo;

/**
 * Needed to override the reflective tests in {@link org.elasticsearch.xpack.esql.tree.EsqlNodeSubclassTests}, which builds a
 * node from arguments it draws one by one: the list a predicate carries must be the field at its path, and two names drawn
 * apart are not.
 * <p>
 * Provides {@link #randomDatasetNestedPredicate()} for that suite to delegate to when it needs this node, as the predicate
 * itself or as a child of another node. Also covers what the constructor requires of the list.
 */
public class DatasetNestedPredicateTests extends AbstractNodeTestCase<DatasetNestedPredicate, Expression> {

    public static DatasetNestedPredicate randomDatasetNestedPredicate() {
        List<String> relativePaths = randomRelativePaths(between(0, 3));
        String path = randomAlphaOfLength(5);
        return predicate(path, relativePaths, randomBody(), list(path, relativePaths));
    }

    @Override
    protected DatasetNestedPredicate randomInstance() {
        return randomDatasetNestedPredicate();
    }

    @Override
    protected DatasetNestedPredicate mutate(DatasetNestedPredicate instance) {
        return instance.replaceChildren(List.of(randomValueOtherThan(instance.body(), DatasetNestedPredicateTests::randomBody)));
    }

    @Override
    protected DatasetNestedPredicate copy(DatasetNestedPredicate instance) {
        return instance.replaceChildren(instance.children());
    }

    /** The body is the one child, so {@link DatasetNestedPredicate#replaceChildren} covers it and this covers the list. */
    @Override
    public void testTransform() {
        DatasetNestedPredicate node = randomDatasetNestedPredicate();
        assertEquals(node, node.transformPropertiesOnly(Object.class, p -> p));

        DatasetField list = node.list().withNullability(node.list().nullable() == false);
        DatasetNestedPredicate transformed = (DatasetNestedPredicate) node.transformPropertiesOnly(DatasetField.class, p -> list);
        assertEquals(list, transformed.list());
        assertEquals(node.source(), transformed.source());
        assertEquals(node.path(), transformed.path());
        assertEquals(node.body(), transformed.body());
        assertEquals(node.inputs(), transformed.inputs());
        assertEquals(node.relativePaths(), transformed.relativePaths());
    }

    @Override
    public void testReplaceChildren() {
        DatasetNestedPredicate node = randomDatasetNestedPredicate();
        Expression body = randomValueOtherThan(node.body(), DatasetNestedPredicateTests::randomBody);

        DatasetNestedPredicate replaced = node.replaceChildren(List.of(body));
        assertEquals(node.source(), replaced.source());
        assertEquals(List.of(body), replaced.children());
        assertEquals(body, replaced.body());
        assertEquals(node.path(), replaced.path());
        assertEquals(node.inputs(), replaced.inputs());
        assertEquals(node.relativePaths(), replaced.relativePaths());
        assertEquals(node.list(), replaced.list());
    }

    public void testDatasetPredicateIsNotSerialized() {
        DatasetNestedPredicate predicate = randomDatasetNestedPredicate();
        expectThrows(UnsupportedOperationException.class, () -> predicate.writeTo(new BytesStreamOutput()));
        expectThrows(UnsupportedOperationException.class, predicate::getWriteableName);
    }

    public void testListIsPartOfEquality() {
        DatasetNestedPredicate predicate = randomDatasetNestedPredicate();
        assertEquals(predicate, copy(predicate));
        assertEquals(predicate.hashCode(), copy(predicate).hashCode());

        DatasetField other = predicate.list().withNullability(predicate.list().nullable() == false);
        DatasetNestedPredicate relisted = (DatasetNestedPredicate) predicate.transformPropertiesOnly(DatasetField.class, p -> other);
        assertNotEquals(predicate, relisted);
        assertNotEquals(predicate.hashCode(), relisted.hashCode());
    }

    public void testRequiresAList() {
        DatasetField struct = DatasetField.struct("items", true, Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true)));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> predicate("items", List.of(), randomBody(), struct)
        );
        assertThat(e.getMessage(), equalTo("NESTED_ANY over a dataset requires a list of elements, not [struct]"));
    }

    /** The list keeps the name it has in its own parent, which is the last name of the path. */
    public void testRequiresTheListAtThePath() {
        DatasetField parts = list("parts", List.of("pn"));
        assertThat(predicate("items.parts", List.of("pn"), randomBody(), parts).list(), equalTo(parts));
        assertThat(predicate("parts", List.of("pn"), randomBody(), parts).list(), equalTo(parts));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> predicate("items.other", List.of("pn"), randomBody(), parts)
        );
        assertThat(e.getMessage(), equalTo("list [parts] is not the field at [items.other]"));
    }

    private static DatasetNestedPredicate predicate(String path, List<String> relativePaths, Expression body, DatasetField list) {
        List<Attribute> inputs = new ArrayList<>(relativePaths.size());
        for (int i = 0; i < relativePaths.size(); i++) {
            inputs.add(randomReferenceAttribute(false));
        }
        return new DatasetNestedPredicate(randomSource(), path, body, inputs, relativePaths, list, EsqlTestUtils.TEST_CFG);
    }

    /**
     * A list of structs holding exactly the element fields of {@code relativePaths}, as a bound predicate's list does. The
     * list is named as it is in its own parent, which is the last name of {@code path}, and a dotted relative path is a
     * value inside a struct.
     */
    static DatasetField list(String path, List<String> relativePaths) {
        Map<String, DatasetField> fields = new HashMap<>();
        for (String relative : relativePaths) {
            int dot = relative.lastIndexOf('.');
            DatasetField leaf = DatasetField.value(relative.substring(dot + 1), DataType.LONG, true);
            DatasetField field = dot < 0 ? leaf : DatasetField.struct(relative.substring(0, dot), true, Map.of(leaf.name(), leaf));
            fields.put(field.name(), field);
        }
        return DatasetField.list(path.substring(path.lastIndexOf('.') + 1), true, DatasetField.struct("e", true, fields));
    }

    private static Expression randomBody() {
        return randomReferenceAttribute(false);
    }

    private static List<String> randomRelativePaths(int size) {
        List<String> paths = new ArrayList<>(size);
        while (paths.size() < size) {
            String path = randomAlphaOfLength(4);
            if (paths.contains(path) == false) {
                paths.add(path);
            }
        }
        return paths;
    }
}
