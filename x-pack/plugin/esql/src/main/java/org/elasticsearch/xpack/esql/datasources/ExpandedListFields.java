/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * What a scan that expands a list keeps in step: the list it has, with the element fields to read, and its columns. Each of
 * those fields is a column named {@code <list>.<path>} by its name in the file. A column of the file can have such a name
 * without being a field of the list, so a column stands for a field only when its whole name is the path to it through
 * structs: a name that stops at a struct, or goes through a list or a map of the element, stands for none.
 */
public final class ExpandedListFields {

    private ExpandedListFields() {}

    /**
     * Whether a column is below {@code expandedList} by its name in the file, which {@code renames} gives. This is wide on
     * purpose: it also covers a top-level column of the file that has such a name.
     *
     * @param expandedList {@code null} when the scan expands nothing
     */
    public static boolean isBelow(@Nullable DatasetField expandedList, String columnName, Map<String, String> renames) {
        return expandedList != null && PhysicalNames.translate(columnName, renames).startsWith(expandedList.name() + ".");
    }

    /** Whether a column is below any of {@code expandedColumns}; see {@link #isBelow}. */
    public static boolean isBelowAny(List<DatasetField> expandedColumns, String columnName, Map<String, String> renames) {
        for (DatasetField expanded : expandedColumns) {
            if (isBelow(expanded, columnName, renames)) {
                return true;
            }
        }
        return false;
    }

    /** {@code expandedList} with only the element fields that are among {@code columns}. */
    @Nullable
    public static DatasetField narrowTo(@Nullable DatasetField expandedList, List<Attribute> columns, Map<String, String> renames) {
        if (expandedList == null) {
            return null;
        }
        Set<String> namesInFile = new HashSet<>();
        for (Attribute column : columns) {
            namesInFile.add(PhysicalNames.translate(column.name(), renames));
        }
        // A leaf's path starts with the element's own name, which the column's name does not have.
        return expandedList.retainLeaves(
            path -> namesInFile.contains(expandedList.name() + path.substring(DatasetField.ELEMENT_NAME.length()))
        );
    }

    /**
     * Fails for a scan that expands a list and has a filter for the reader on one of its fields. The reader matches such a
     * filter against a file's own columns and statistics, and the list's fields are not among them.
     *
     * @throws IllegalStateException when {@code pushed} has such a filter
     */
    public static void checkNoneBelow(@Nullable DatasetField expandedList, List<Expression> pushed, Map<String, String> renames) {
        if (expandedList == null) {
            return;
        }
        for (Expression filter : pushed) {
            if (referencesBelow(expandedList, filter, renames)) {
                throw new IllegalStateException(
                    "a scan that expands [" + expandedList.name() + "] cannot give the reader the filter [" + filter + "]"
                );
            }
        }
    }

    /** Whether {@code expression} reads a column that is below {@code expandedList}; see {@link #isBelow}. */
    public static boolean referencesBelow(@Nullable DatasetField expandedList, Expression expression, Map<String, String> renames) {
        return expandedList != null && expression.references().stream().anyMatch(a -> isBelow(expandedList, a.name(), renames));
    }

    /**
     * Fails for a scan that would read an element field it has no column for, or the list itself as a column beside its
     * expansion, which no query can cause.
     *
     * @throws IllegalStateException when {@code expandedList} is not a list of structs, has such a field, or is itself a column
     */
    public static void check(@Nullable DatasetField expandedList, List<Attribute> columns, Map<String, String> renames) {
        if (expandedList == null) {
            return;
        }
        DatasetField element = expandedList.element();
        if (element == null || element.kind() != DatasetField.Kind.STRUCT) {
            throw new IllegalStateException("a scan cannot expand [" + expandedList.name() + "], which is not a list of structs");
        }
        for (Attribute column : columns) {
            if (PhysicalNames.translate(column.name(), renames).equals(expandedList.name())) {
                throw new IllegalStateException("a scan that expands [" + expandedList.name() + "] cannot also read it as a column");
            }
        }
        if (expandedList.equals(narrowTo(expandedList, columns, renames)) == false) {
            throw new IllegalStateException(
                "a scan that expands ["
                    + expandedList.name()
                    + "] needs a column for each field it reads there, but reads "
                    + expandedList
                    + " with the columns "
                    + columns.stream().map(Attribute::name).toList()
            );
        }
    }
}
