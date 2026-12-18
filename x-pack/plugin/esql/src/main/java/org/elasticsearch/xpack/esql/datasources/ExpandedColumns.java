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
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Helpers for a scan that expands columns. Each column to expand is a list of structs, such as {@code items}. The scan reads
 * the element fields it needs as its own columns, named by their name in the file, such as {@code items.qty}. These helpers
 * keep the columns to expand consistent with the scan's columns.
 * <p>
 * A scan column counts as an element field only when its whole name is the path to that field through structs. A name that
 * stops at a struct, such as {@code items.meta}, matches no field. Neither does a name that goes through a list or a map in
 * the element, such as {@code items.attrs._key}.
 * <p>
 * A scan that expands {@code items} reads no other column whose name starts with {@code items.}. Such a column could be a
 * field the description lacks, or a file column that only looks like an element field. A reader would read it as null, or
 * from the wrong place, so {@link #check} refuses the scan.
 * <p>
 * An empty list of columns to expand means the scan expands nothing.
 */
public final class ExpandedColumns {

    private ExpandedColumns() {}

    /**
     * True when the column's name in the file is a column to expand, or starts with one, such as {@code items} or
     * {@code items.qty} under {@code items}. {@code renames} gives the name in the file. The match is wide on purpose: a
     * top-level file column whose name happens to start with {@code items.} matches too. A scan cannot read such a column,
     * nor the column to expand itself, since {@link #check} refuses both. So among a scan's own columns this is true exactly
     * for the element fields.
     */
    public static boolean isExpandedOrBelow(List<DatasetField> expandedColumns, String columnName, Map<String, String> renames) {
        if (expandedColumns.isEmpty()) {
            return false;
        }
        String nameInFile = PhysicalNames.translate(columnName, renames);
        for (DatasetField expanded : expandedColumns) {
            if (ExpansionRequest.covers(expanded.name(), nameInFile)) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the column's name in the file starts with the name of a column to expand and a dot, such as {@code items.qty}
     * under {@code items}. Unlike {@link #isExpandedOrBelow}, the column to expand itself does not match.
     */
    public static boolean isBelow(List<DatasetField> expandedColumns, String columnName, Map<String, String> renames) {
        String nameInFile = PhysicalNames.translate(columnName, renames);
        for (DatasetField expanded : expandedColumns) {
            if (isBelow(expanded, nameInFile)) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the column's name in the file starts with the name of a column to expand and a dot, such as {@code items.qty}
     * under {@code items}. Unlike {@link #isExpandedOrBelow}, the column to expand itself does not match.
     */
    public static boolean isBelow(List<DatasetField> expandedColumns, String columnName, Map<String, String> renames) {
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
     * Returns each column to expand with only the element fields that have a column among {@code columns}. The order is
     * kept. A column to expand that keeps no element field stays in the list, with an empty element.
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
            narrowed.add(expanded.withChildFields(path -> namesInFile.contains(expanded.name() + "." + path)));
        }
        return List.copyOf(narrowed);
    }

    /**
     * Fails when a filter given to the reader reads a column to expand or an element field. This guards against a planner
     * mistake: a rule that pushes such a filter into a scan that expands, or that moves an expansion into a scan that already
     * has such a filter. For example, a scan that expands {@code items} cannot give the reader the filter
     * {@code items.qty > 5}, nor {@code items IS NOT NULL}. The reader matches a filter against the file's rows, and the scan
     * returns element rows.
     *
     * @throws IllegalStateException when {@code pushed} has such a filter
     */
    public static void checkNoFilterOnExpanded(List<DatasetField> expandedColumns, List<Expression> pushed, Map<String, String> renames) {
        if (expandedColumns.isEmpty()) {
            return;
        }
        for (Expression filter : pushed) {
            if (filter.references().stream().anyMatch(a -> isExpandedOrBelow(expandedColumns, a.name(), renames))) {
                throw new IllegalStateException(
                    "a scan that expands " + names(expandedColumns) + " cannot give the reader the filter [" + filter + "]"
                );
            }
        }
    }

    /**
     * Fails when the columns to expand do not fit the scan's columns. Each column to expand must be a list of structs that
     * {@link ExpansionRequest#of} accepts, so the reader can be asked for it: each element field it reads is a value, not a
     * list or a map, and no two have one path. Each element field it reads needs a scan column. The scan cannot also read
     * the column to expand itself as a column.
     * No column is expanded twice, and none lies below another, such as {@code items.sub} below {@code items}. No query asks
     * for those last two.
     * <p>
     * The other way round, each scan column below a column to expand must be one of the element fields it reads. A scan
     * that expands {@code items} with the field {@code x} cannot read {@code items.s}. Neither can it read
     * {@code items.meta} when {@code meta} is a struct in the element, since that is no field.
     *
     * @throws IllegalStateException when any of these rules is broken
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
        }
        // Only after the loop above: a column below another one to expand would also fail the check of each column
        for (DatasetField expanded : expandedColumns) {
            check(expanded, columns, renames);
        }
        for (DatasetField expanded : expandedColumns) {
            checkElementColumns(expanded, columns, renames);
        }
    }

    /** Fails when an element field's column does not have the field's type. */
    private static void checkElementColumns(DatasetField expanded, List<Attribute> columns, Map<String, String> renames) {
        Map<String, DatasetField> fields = ExpansionRequest.of(expanded).children();
        for (Attribute column : columns) {
            DatasetField field = fields.get(PhysicalNames.translate(column.name(), renames));
            if (field == null) {
                continue;
            }
            if (column.dataType() != field.dataType()) {
                throw new IllegalStateException(
                    "a scan that expands ["
                        + expanded.name()
                        + "] cannot read ["
                        + column.name()
                        + "] as ["
                        + column.dataType().typeName()
                        + "], the field is ["
                        + field.dataType().typeName()
                        + "]"
                );
            }
        }
    }

    private static void check(DatasetField expanded, List<Attribute> columns, Map<String, String> renames) {
        // The reader is asked for the same column, so the scan refuses what the reader would
        ExpansionRequest request;
        try {
            request = ExpansionRequest.of(expanded);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("a scan " + e.getMessage(), e);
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
        for (Attribute column : columns) {
            String nameInFile = PhysicalNames.translate(column.name(), renames);
            if (isBelow(expanded, nameInFile) && request.children().containsKey(nameInFile) == false) {
                String read = nameInFile.equals(column.name())
                    ? "[" + column.name() + "],"
                    : "[" + column.name() + "], named [" + nameInFile + "] in the file,";
                throw new IllegalStateException(
                    "a scan that expands [" + expanded.name() + "] cannot read " + read + " which is not one of the fields it reads there"
                );
            }
        }
    }

    private static List<String> names(List<DatasetField> expandedColumns) {
        return expandedColumns.stream().map(DatasetField::name).toList();
    }
}
