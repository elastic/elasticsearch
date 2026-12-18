/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;

import java.util.Objects;

/**
 * A {@code NESTED_ANY} that a scan applies while it reads, so a reader drops the rows it rejects. It sits beside the scan's
 * other state rather than in its pushed filter: the pushed filter is rebuilt for each file from expressions over columns, and a
 * nested predicate reads the elements of a list that no column names.
 *
 * @param level the rows the filter drops: empty for file rows. A filter below an expansion would name the expanded list
 * @param list the dataset's own list of structs, keeping only the element fields the predicate's body uses. Its name is the
 *             leaf name, such as {@code parts} for {@code items.parts}. Locate the list by {@link #path()}
 * @param predicate the predicate, as the query wrote it
 * @param negated whether the filter keeps the rows for which the predicate is {@code false} instead of {@code true}
 */
public record NestedFilter(String level, DatasetField list, DatasetNestedPredicate predicate, boolean negated) {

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

    /** The path of the list from the root of the dataset, such as {@code items.parts}. */
    public String path() {
        return predicate.path();
    }

    /** The filter of file rows for {@code predicate}, over the list it carries. */
    public static NestedFilter of(DatasetNestedPredicate predicate, boolean negated) {
        return new NestedFilter(FILE_ROWS, predicate.list(), predicate, negated);
    }
}
