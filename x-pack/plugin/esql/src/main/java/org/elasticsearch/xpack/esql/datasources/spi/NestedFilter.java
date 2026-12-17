/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A {@code NESTED_ANY} that a scan applies while it reads, so a reader drops the rows it rejects. It sits beside the scan's
 * other state rather than in its pushed filter: the pushed filter is rebuilt for each file from expressions over columns, and a
 * nested predicate reads the elements of a list that no column names.
 *
 * @param level the rows the filter drops: empty for file rows. A filter below an expansion would name the expanded list
 * @param list the list of structs the predicate reads, keeping only the element fields its body uses
 * @param predicate the predicate, as the query wrote it
 * @param negated whether the filter keeps the rows for which the predicate is {@code false} instead of {@code true}
 */
public record NestedFilter(String level, DatasetField list, NestedPredicate predicate, boolean negated) {

    public static final String FILE_ROWS = "";

    public NestedFilter {
        Objects.requireNonNull(predicate);
        if (level.isEmpty() == false) {
            throw new IllegalArgumentException("a filter of the rows of [" + level + "] is not supported, only file rows");
        }
        if (list.kind() != DatasetField.Kind.LIST || list.element() == null) {
            throw new IllegalArgumentException("[" + list.name() + "] is not a list");
        }
    }

    /** The filter of file rows for {@code predicate}, with the list built from the element fields its body reads. */
    public static NestedFilter of(NestedPredicate predicate, boolean negated) {
        Node element = new Node();
        List<Attribute> inputs = predicate.inputs();
        for (int i = 0; i < inputs.size(); i++) {
            Node node = element;
            for (String step : predicate.relativePaths().get(i).split("\\.")) {
                node = node.children.computeIfAbsent(step, name -> new Node());
            }
            node.leaf = inputs.get(i);
        }
        DatasetField list = DatasetField.list(predicate.path(), true, element.field(DatasetField.ELEMENT_NAME));
        return new NestedFilter(FILE_ROWS, list, predicate, negated);
    }

    private static final class Node {
        private final Map<String, Node> children = new LinkedHashMap<>();
        private Attribute leaf;

        DatasetField field(String name) {
            if (leaf != null) {
                return DatasetField.value(name, leaf.dataType(), leaf.nullable() != Nullability.FALSE);
            }
            Map<String, DatasetField> fields = new LinkedHashMap<>();
            children.forEach((childName, child) -> fields.put(childName, child.field(childName)));
            return DatasetField.struct(name, true, fields);
        }
    }
}
