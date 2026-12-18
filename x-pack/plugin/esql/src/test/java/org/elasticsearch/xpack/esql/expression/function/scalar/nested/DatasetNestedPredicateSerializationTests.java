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
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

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

    private DatasetNestedPredicate predicate(String path, List<String> relativePaths) {
        return predicate(path, relativePaths, DatasetNestedPredicateTests.list(path, relativePaths));
    }

    private DatasetNestedPredicate predicate(String path, List<String> relativePaths, DatasetField list) {
        List<Attribute> inputs = new ArrayList<>(relativePaths.size());
        for (String ignored : relativePaths) {
            inputs.add(randomReferenceAttribute(false));
        }
        return new DatasetNestedPredicate(randomSource(), path, randomChild(), inputs, relativePaths, list, configuration());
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
