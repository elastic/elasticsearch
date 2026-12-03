/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

/**
 * The lists of structs in a Parquet schema: a {@code LIST} whose element is a group. A {@code LIST} of primitives is a
 * multivalued column and a {@code MAP} is an unsupported one; neither is described. An element may hold plain values and
 * structs of plain values, which read as dotted fields; a field whose own name holds a dot is left out. A list, a map
 * or a field with no type inside an element makes the list unreadable.
 */
final class ParquetCollections {
    private ParquetCollections() {}

    /**
     * A list of structs in a file's schema.
     *
     * @param path       the list's dotted name in the file's schema, which is the name of the column it reads as
     * @param leaves     the element's fields, by name relative to {@code path}, sorted by name; empty when unreadable
     * @param unreadable why the list cannot be read one element at a time, or {@code null} when it can
     */
    record Collection(String path, List<Leaf> leaves, @Nullable String unreadable) {
        Collection {
            leaves = List.copyOf(leaves);
        }
    }

    /**
     * One field of an element.
     *
     * @param name relative to the list's path; a field of a struct inside the element is dotted
     * @param type the type the same field has as a column
     */
    record Leaf(String name, DataType type) {}

    /** The lists of structs of {@code schema}, in schema order. */
    static List<Collection> describe(MessageType schema) {
        return describe(schema, name -> {}, Integer.MAX_VALUE);
    }

    /**
     * As {@link #describe(MessageType)}, telling {@code charge} the dotted path of every field it visits inside an element. A list
     * whose element holds more than {@code maxLeaves} fields is unreadable.
     */
    static List<Collection> describe(MessageType schema, Consumer<String> charge, int maxLeaves) {
        List<Collection> out = new ArrayList<>();
        // A top-level field whose own name holds a dot is a column of that name, which a list's dotted path must not share
        Set<String> dottedColumns = new HashSet<>();
        for (Type field : schema.getFields()) {
            if (field.getName().indexOf('.') >= 0) {
                dottedColumns.add(field.getName());
            }
        }
        Walk walk = new Walk(charge, maxLeaves, dottedColumns);
        for (Type field : schema.getFields()) {
            describe(field, field.getName(), 1, out, walk);
        }
        return out;
    }

    /**
     * What every walk shares: the charge for each field visited inside an element, the cap on the fields of one element,
     * and the top-level columns whose own names hold a dot.
     */
    private record Walk(Consumer<String> charge, int maxLeaves, Set<String> dottedColumns) {}

    private static void describe(Type field, String path, int depth, List<Collection> out, Walk walk) {
        // Past the flattening depth the column walk emits one unsupported column and names nothing below it. A list is
        // named by its dotted path, so one whose own name, or whose struct's name, holds a dot would resolve to another
        // field or to none.
        if (field.isPrimitive() || depth > ParquetFormatReader.MAX_STRUCT_FLATTENING_DEPTH || field.getName().indexOf('.') >= 0) {
            return;
        }
        GroupType group = field.asGroupType();
        GroupType element = element(group);
        if (element != null) {
            if (walk.dottedColumns().contains(path) == false) {
                out.add(collection(path, element, depth, walk));
            }
            return;
        }
        // A repeated group with no annotation is a list in Parquet's older layout, not a struct: the elements of a list
        // below it would be merged across its entries, so nothing under it is described
        if (group.getLogicalTypeAnnotation() == null && group.isRepetition(Type.Repetition.REPEATED) == false) {
            for (Type child : group.getFields()) {
                describe(child, path + "." + child.getName(), depth + 1, out, walk);
            }
        }
    }

    /**
     * The element group of a list of structs, or {@code null} when {@code group} is not one. A list that is itself
     * repeated is not one: its elements would be merged across the entries of the repetition around it. Nor is a list
     * whose element is a list or a map.
     */
    @Nullable
    private static GroupType element(GroupType group) {
        if (group.isRepetition(Type.Repetition.REPEATED)) {
            return null;
        }
        Type elementType = ParquetFormatReader.listElementOf(group);
        if (elementType == null || elementType.isPrimitive() || elementType.getLogicalTypeAnnotation() != null) {
            return null;
        }
        return elementType.asGroupType();
    }

    private static Collection collection(String path, GroupType element, int depth, Walk walk) {
        List<Leaf> leaves = new ArrayList<>();
        String[] unreadable = new String[1];
        leaves(element, "", path, depth + 1, leaves, unreadable, walk);
        if (unreadable[0] != null) {
            return new Collection(path, List.of(), unreadable[0]);
        }
        leaves.sort(Comparator.comparing(Leaf::name));
        return new Collection(path, leaves, null);
    }

    /**
     * Adds the element's fields to {@code out}, or sets {@code unreadable} and stops at the first field that cannot be
     * read. A plain value is one field, typed as the same field is as a column
     * ({@link ParquetFormatReader#convertParquetTypeToEsql}); a struct's fields are further fields of the same element, as
     * long as their depth in the file's schema is within the column walk's flattening depth. A list in either layout, a map,
     * and a field with no type each make the whole list unreadable. Each field is charged by its dotted path, the name the record keeps.
     */
    private static void leaves(GroupType group, String prefix, String path, int depth, List<Leaf> out, String[] unreadable, Walk walk) {
        if (depth > ParquetFormatReader.MAX_STRUCT_FLATTENING_DEPTH) {
            unreadable[0] = "["
                + path
                + "] holds a field more than ["
                + ParquetFormatReader.MAX_STRUCT_FLATTENING_DEPTH
                + "] levels deep in the file's schema, which cannot be read";
            return;
        }
        for (Type child : group.getFields()) {
            if (unreadable[0] != null) {
                return;
            }
            String name = prefix + child.getName();
            walk.charge().accept(path + "." + name);
            if (out.size() >= walk.maxLeaves()) {
                unreadable[0] = "[" + path + "] holds more than [" + walk.maxLeaves() + "] fields in each element, which cannot be read";
                return;
            }
            if (child.getName().indexOf('.') >= 0) {
                // A field is named by its dotted path inside the element, so one whose own name holds a dot would
                // resolve to another field, or to none; it is not offered
                continue;
            }
            LogicalTypeAnnotation logical = child.getLogicalTypeAnnotation();
            if (logical instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation
                || logical instanceof LogicalTypeAnnotation.MapKeyValueTypeAnnotation) {
                unreadable[0] = "[" + path + "] holds a map at [" + path + "." + name + "] inside its elements, which cannot be read";
                return;
            }
            // A repeated field with no annotation is a list in Parquet's older layout, of values or of structs
            if (logical instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation || child.isRepetition(Type.Repetition.REPEATED)) {
                unreadable[0] = "["
                    + path
                    + "] holds a list at ["
                    + path
                    + "."
                    + name
                    + "] inside its elements; only one level of nesting is supported";
                return;
            }
            if (child.isPrimitive() == false && logical instanceof LogicalTypeAnnotation.VariantLogicalTypeAnnotation == false) {
                leaves(child.asGroupType(), name + ".", path, depth + 1, out, unreadable, walk);
                continue;
            }
            DataType type = child.isPrimitive() ? ParquetFormatReader.convertParquetTypeToEsql(child) : DataType.UNSUPPORTED;
            if (type == DataType.UNSUPPORTED) {
                unreadable[0] = "["
                    + path
                    + "] holds a field of an unsupported type at ["
                    + path
                    + "."
                    + name
                    + "] inside its elements, which cannot be read";
                return;
            }
            out.add(new Leaf(name, type));
        }
    }
}
