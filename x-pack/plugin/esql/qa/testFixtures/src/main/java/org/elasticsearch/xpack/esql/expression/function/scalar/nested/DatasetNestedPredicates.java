/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds a {@link DatasetNestedPredicate} the way the bind step does, with the list pruned to the element fields its inputs
 * name, for tests that need a predicate without an analyzed dataset.
 */
public final class DatasetNestedPredicates {
    private DatasetNestedPredicates() {}

    public static DatasetNestedPredicate of(
        Source source,
        String path,
        Expression body,
        List<Attribute> inputs,
        List<String> relativePaths,
        Configuration configuration
    ) {
        Node element = new Node();
        for (int i = 0; i < inputs.size(); i++) {
            Node node = element;
            for (String step : relativePaths.get(i).split("\\.")) {
                node = node.children.computeIfAbsent(step, name -> new Node());
            }
            node.leaf = inputs.get(i);
        }
        DatasetField list = DatasetField.list(path, true, element.field(DatasetField.ELEMENT_NAME));
        return new DatasetNestedPredicate(source, path, body, inputs, relativePaths, list, configuration);
    }

    private static final class Node {
        private final Map<String, Node> children = new LinkedHashMap<>();
        private Attribute leaf;

        DatasetField field(String name) {
            if (leaf != null) {
                return DatasetField.value(name, leaf.dataType(), true);
            }
            Map<String, DatasetField> fields = new LinkedHashMap<>();
            children.forEach((childName, child) -> fields.put(childName, child.field(childName)));
            return DatasetField.struct(name, true, fields);
        }
    }
}
