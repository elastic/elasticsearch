/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.expression.function.ReferenceAttributeTestUtils.randomReferenceAttribute;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class DatasetNestedPredicateSerializationTests extends AbstractExpressionSerializationTests<DatasetNestedPredicate> {
    @Override
    protected DatasetNestedPredicate createTestInstance() {
        return predicate(randomPath(), randomRelativePaths(between(0, 3)));
    }

    @Override
    protected DatasetNestedPredicate mutateInstance(DatasetNestedPredicate instance) throws IOException {
        String path = instance.path();
        Expression body = instance.body();
        List<String> relativePaths = instance.relativePaths();
        DatasetField list = instance.list();
        switch (between(0, 3)) {
            case 0 -> {
                return predicate(randomValueOtherThan(path, DatasetNestedPredicateSerializationTests::randomPath), relativePaths);
            }
            case 1 -> body = randomValueOtherThan(body, AbstractExpressionSerializationTests::randomChild);
            case 2 -> {
                return predicate(path, randomValueOtherThan(relativePaths, () -> randomRelativePaths(relativePaths.size() + 1)));
            }
            case 3 -> list = list.withNullability(list.nullable() == false);
            default -> throw new UnsupportedOperationException();
        }
        return new DatasetNestedPredicate(instance.source(), path, body, instance.inputs(), relativePaths, list, instance.configuration());
    }

    public void testWriteToRefusesNodesWithoutDatasetNestedPredicates() throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(TransportVersionUtils.randomVersionNotSupporting(DatasetNestedPredicate.VERSION));
            IOException e = expectThrows(IOException.class, () -> createTestInstance().writeTo(out));
            assertThat(e.getMessage(), containsString("NESTED_ANY over a dataset requires dataset nested predicate transport support"));
        }
    }

    public void testRoundTripKeepsTheListTheBodyReads() throws IOException {
        DatasetNestedPredicate predicate = predicate("items", List.of("sku", "dims.w"));
        DatasetNestedPredicate copy = copyInstance(predicate);
        assertThat(copy.list(), equalTo(predicate.list()));
        assertThat(copy.list().childFields().keySet(), equalTo(predicate.list().childFields().keySet()));
        assertThat(copy.path(), equalTo("items"));
    }

    public void testRequiresAList() {
        DatasetField struct = DatasetField.struct("items", true, Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true)));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> predicate("items", List.of(), struct));
        assertThat(e.getMessage(), equalTo("NESTED_ANY over a dataset requires a list of elements, not [struct]"));
    }

    public void testRequiresTheListAtThePath() {
        DatasetField parts = list("parts", List.of("pn"));
        assertThat(predicate("items.parts", List.of("pn"), parts).list(), equalTo(parts));
        assertThat(predicate("parts", List.of("pn"), parts).list(), equalTo(parts));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> predicate("items.other", List.of("pn"), parts));
        assertThat(e.getMessage(), equalTo("list [parts] is not the field at [items.other]"));
    }

    private DatasetNestedPredicate predicate(String path, List<String> relativePaths) {
        return predicate(path, relativePaths, list(path.substring(path.lastIndexOf('.') + 1), relativePaths));
    }

    private DatasetNestedPredicate predicate(String path, List<String> relativePaths, DatasetField list) {
        List<Attribute> inputs = new ArrayList<>(relativePaths.size());
        for (String ignored : relativePaths) {
            inputs.add(randomReferenceAttribute(false));
        }
        return new DatasetNestedPredicate(randomSource(), path, randomChild(), inputs, relativePaths, list, configuration());
    }

    /** A list of structs holding exactly the element fields of {@code relativePaths}, as a bound predicate's list does. */
    private static DatasetField list(String name, List<String> relativePaths) {
        Map<String, DatasetField> fields = new HashMap<>();
        for (String relative : relativePaths) {
            DatasetField leaf = DatasetField.value(relative.substring(relative.lastIndexOf('.') + 1), DataType.LONG, true);
            int dot = relative.lastIndexOf('.');
            DatasetField field = dot < 0 ? leaf : DatasetField.struct(relative.substring(0, dot), true, Map.of(leaf.name(), leaf));
            fields.put(field.name(), field);
        }
        return DatasetField.list(name, true, DatasetField.struct("e", true, fields));
    }

    private static String randomPath() {
        return randomAlphaOfLength(5);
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
