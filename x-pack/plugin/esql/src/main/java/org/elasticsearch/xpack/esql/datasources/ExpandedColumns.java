/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * What a scan that expands columns keeps in step: each column to expand, a list of structs with the element fields to read,
 * and the scan's own columns. Each of those fields is a scan column named {@code <column>.<path>} by its name in the file. A
 * column of the file can have such a name without being a field of the column to expand, so a scan column stands for a
 * field only when its whole name is the path to it through structs: a name that stops at a struct, or goes through a list
 * or a map of the element, stands for none. An empty list of columns to expand means the scan expands nothing.
 */
public final class ExpandedColumns {

    private ExpandedColumns() {}

    /**
     * Whether a column is below any of {@code expandedColumns} by its name in the file, which {@code renames} gives. This is
     * wide on purpose: it also covers a top-level column of the file that has such a name.
     */
    public static boolean isBelow(List<DatasetField> expandedColumns, String columnName, Map<String, String> renames) {
        if (expandedColumns.isEmpty()) {
            return false;
        }
        String nameInFile = PhysicalNames.translate(columnName, renames);
        for (DatasetField expanded : expandedColumns) {
            if (isBelow(expanded, nameInFile)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isBelow(DatasetField expanded, String nameInFile) {
        return nameInFile.startsWith(expanded.name() + ".");
    }

    /**
     * Each of {@code expandedColumns} with only the element fields that are among {@code columns}, in the same order. A
     * column to expand whose element keeps no field stays.
     */
    public static List<DatasetField> narrowTo(List<DatasetField> expandedColumns, List<Attribute> columns, Map<String, String> renames) {
        if (expandedColumns.isEmpty()) {
            return expandedColumns;
        }
        Set<String> namesInFile = new HashSet<>();
        for (Attribute column : columns) {
            namesInFile.add(PhysicalNames.translate(column.name(), renames));
        }
        List<DatasetField> narrowed = new ArrayList<>(expandedColumns.size());
        for (DatasetField expanded : expandedColumns) {
            // A leaf's path starts with the element's own name, which the column's name does not have.
            narrowed.add(
                expanded.retainLeaves(path -> namesInFile.contains(expanded.name() + path.substring(DatasetField.ELEMENT_NAME.length())))
            );
        }
        return List.copyOf(narrowed);
    }

    /**
     * Fails for a scan that expands columns and has a filter for the reader on one of their fields. The reader matches such
     * a filter against a file's own columns and statistics, and the element fields are not among them.
     *
     * @throws IllegalStateException when {@code pushed} has such a filter
     */
    public static void checkNoneBelow(List<DatasetField> expandedColumns, List<Expression> pushed, Map<String, String> renames) {
        for (Expression filter : pushed) {
            if (referencesBelow(expandedColumns, filter, renames)) {
                throw new IllegalStateException(
                    "a scan that expands " + names(expandedColumns) + " cannot give the reader the filter [" + filter + "]"
                );
            }
        }
    }

    /** Whether {@code expression} reads a column that is below any of {@code expandedColumns}; see {@link #isBelow}. */
    public static boolean referencesBelow(List<DatasetField> expandedColumns, Expression expression, Map<String, String> renames) {
        return expandedColumns.isEmpty() == false
            && expression.references().stream().anyMatch(a -> isBelow(expandedColumns, a.name(), renames));
    }

    /**
     * Fails for a scan that would read an element field it has no column for, read a column to expand as a column beside
     * its expansion, or expand one column twice or one column below another, which no query can cause.
     *
     * @throws IllegalStateException when a column to expand is not a list of structs, has such a field, is itself a column
     *     of the scan, or shares its name with or lies below another column to expand
     */
    public static void check(List<DatasetField> expandedColumns, List<Attribute> columns, Map<String, String> renames) {
        for (int i = 0; i < expandedColumns.size(); i++) {
            DatasetField expanded = expandedColumns.get(i);
            for (int j = 0; j < expandedColumns.size(); j++) {
                DatasetField other = expandedColumns.get(j);
                if (j > i && other.name().equals(expanded.name())) {
                    throw new IllegalStateException("a scan cannot expand [" + expanded.name() + "] twice");
                }
                if (isBelow(other, expanded.name())) {
                    throw new IllegalStateException(
                        "a scan cannot expand [" + expanded.name() + "], which is below [" + other.name() + "] that it also expands"
                    );
                }
            }
            check(expanded, columns, renames);
        }
    }

    private static void check(DatasetField expanded, List<Attribute> columns, Map<String, String> renames) {
        DatasetField element = expanded.element();
        if (element == null || element.kind() != DatasetField.Kind.STRUCT) {
            throw new IllegalStateException("a scan cannot expand [" + expanded.name() + "], which is not a list of structs");
        }
        for (Attribute column : columns) {
            if (PhysicalNames.translate(column.name(), renames).equals(expanded.name())) {
                throw new IllegalStateException("a scan that expands [" + expanded.name() + "] cannot also read it as a column");
            }
        }
        if (expanded.equals(narrowTo(List.of(expanded), columns, renames).getFirst()) == false) {
            throw new IllegalStateException(
                "a scan that expands ["
                    + expanded.name()
                    + "] needs a column for each field it reads there, but reads "
                    + expanded
                    + " with the columns "
                    + columns.stream().map(Attribute::name).toList()
            );
        }
    }

    private static List<String> names(List<DatasetField> expandedColumns) {
        return expandedColumns.stream().map(DatasetField::name).toList();
    }
}
