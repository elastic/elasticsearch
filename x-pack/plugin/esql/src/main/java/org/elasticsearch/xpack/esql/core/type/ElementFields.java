/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BinaryOperator;
import java.util.function.IntToLongFunction;

/**
 * What one element of a dataset's list of structs holds, as a tree of {@link EsField}s, the shape an index mapping has. A dataset
 * column carries it as {@link ReferenceAttribute#elementField()}, and this class is the only code that builds or reads that tree,
 * so the representation changes in one place.
 * <ul>
 *     <li>The root is an {@link DataType#OBJECT} field named after the column; its properties are the element's fields.</li>
 *     <li>A struct inside the element is an {@link DataType#OBJECT} field whose properties are the struct's fields.</li>
 *     <li>A list of structs inside the element is an {@link UnsupportedEsField} whose properties are its own element's fields.</li>
 *     <li>Anything else is a leaf, of the type the same value has as a top-level column.</li>
 * </ul>
 */
public final class ElementFields {
    private ElementFields() {}

    /**
     * The element of the list of structs {@code column}, from the columns its element's fields give when read as a schema of their
     * own: a struct's fields have dotted names, and a list of structs carries its own element field.
     *
     * @throws IllegalArgumentException when two fields have one name, or a name is both a field and a struct
     */
    public static EsField of(String column, List<Attribute> elementColumns) {
        Map<String, EsField> roots = new TreeMap<>();
        for (Attribute attribute : elementColumns) {
            String[] parts = attribute.name().split("\\.");
            Map<String, EsField> parent = roots;
            for (int i = 0; i < parts.length - 1; i++) {
                EsField node = parent.computeIfAbsent(parts[i], ElementFields::struct);
                if (node.getDataType() != DataType.OBJECT) {
                    throw conflict(column, attribute.name());
                }
                parent = node.getProperties();
            }
            String name = parts[parts.length - 1];
            EsField leaf = leaf(name, attribute);
            if (parent.putIfAbsent(name, leaf) != null) {
                throw conflict(column, attribute.name());
            }
        }
        return new EsField(column, DataType.OBJECT, freeze(roots), false, EsField.TimeSeriesFieldType.NONE);
    }

    /** Whether {@code field} is a list of structs inside an element. */
    public static boolean isCollection(EsField field) {
        return field.getDataType() == DataType.UNSUPPORTED && field.getProperties().isEmpty() == false;
    }

    /**
     * The element two files give for one column under {@code union_by_name}: the fields of both, a field both have of the type
     * {@code widen} gives for its two types, as a top-level column's is. A name that is a struct or a list of structs in one and
     * something else in the other is an unsupported field, as a name that indices map differently is.
     */
    public static EsField union(EsField a, EsField b, BinaryOperator<DataType> widen) {
        return new EsField(a.getName(), DataType.OBJECT, freeze(unionProperties(a, b, widen)), false, EsField.TimeSeriesFieldType.NONE);
    }

    /** The fields of an element and their types, as {@code name:type} by full dotted name, for a message. */
    public static String describe(EsField element) {
        StringBuilder out = new StringBuilder();
        describe(element.getProperties(), "", out);
        return out.toString();
    }

    private static void describe(Map<String, EsField> properties, String prefix, StringBuilder out) {
        for (EsField field : properties.values()) {
            String name = prefix + field.getName();
            if (field.getDataType() == DataType.OBJECT) {
                describe(field.getProperties(), name + ".", out);
                continue;
            }
            if (out.isEmpty() == false) {
                out.append(", ");
            }
            out.append(name).append(':').append(isCollection(field) ? "list of structs" : field.getDataType().typeName());
        }
    }

    /** The heap that {@code field} retains, charging {@code perName} for the name of every node. */
    public static long estimatedBytes(EsField field, IntToLongFunction perName) {
        long bytes = perName.applyAsLong(field.getName().length());
        for (EsField child : field.getProperties().values()) {
            bytes += estimatedBytes(child, perName);
        }
        return bytes;
    }

    private static Map<String, EsField> unionProperties(EsField a, EsField b, BinaryOperator<DataType> widen) {
        Map<String, EsField> merged = new TreeMap<>(a.getProperties());
        for (EsField other : b.getProperties().values()) {
            merged.merge(other.getName(), other, (mine, theirs) -> unionField(mine, theirs, widen));
        }
        return merged;
    }

    private static EsField unionField(EsField a, EsField b, BinaryOperator<DataType> widen) {
        if (a.equals(b)) {
            return a;
        }
        boolean aHolds = holdsFields(a);
        boolean bHolds = holdsFields(b);
        if (aHolds && bHolds && a.getDataType() == b.getDataType()) {
            Map<String, EsField> properties = freeze(unionProperties(a, b, widen));
            return a.getDataType() == DataType.OBJECT
                ? new EsField(a.getName(), DataType.OBJECT, properties, false, EsField.TimeSeriesFieldType.NONE)
                : new UnsupportedEsField(a.getName(), List.of(DataType.UNSUPPORTED.typeName()), null, properties);
        }
        if (aHolds || bHolds) {
            return new UnsupportedEsField(a.getName(), List.of(DataType.UNSUPPORTED.typeName()));
        }
        DataType type = widen.apply(a.getDataType(), b.getDataType());
        return type == DataType.UNSUPPORTED
            ? new UnsupportedEsField(a.getName(), List.of(DataType.UNSUPPORTED.typeName()))
            : new EsField(a.getName(), type, Map.of(), false, EsField.TimeSeriesFieldType.NONE);
    }

    private static boolean holdsFields(EsField field) {
        return field.getDataType() == DataType.OBJECT || isCollection(field);
    }

    private static EsField leaf(String name, Attribute attribute) {
        EsField inner = attribute instanceof ReferenceAttribute reference ? reference.elementField() : null;
        if (inner != null) {
            return new UnsupportedEsField(name, List.of(DataType.UNSUPPORTED.typeName()), null, inner.getProperties());
        }
        if (attribute.dataType() == DataType.UNSUPPORTED) {
            return new UnsupportedEsField(name, List.of(DataType.UNSUPPORTED.typeName()));
        }
        return new EsField(name, attribute.dataType(), Map.of(), false, EsField.TimeSeriesFieldType.NONE);
    }

    private static EsField struct(String name) {
        return new EsField(name, DataType.OBJECT, new TreeMap<>(), false, EsField.TimeSeriesFieldType.NONE);
    }

    /** Makes every level of a tree built here unmodifiable, so a cached tree is safe to share between queries. */
    private static Map<String, EsField> freeze(Map<String, EsField> properties) {
        Map<String, EsField> frozen = new TreeMap<>();
        for (EsField field : properties.values()) {
            frozen.put(field.getName(), field.getProperties().isEmpty() ? field : withProperties(field, freeze(field.getProperties())));
        }
        return Collections.unmodifiableMap(frozen);
    }

    private static EsField withProperties(EsField field, Map<String, EsField> properties) {
        if (field instanceof UnsupportedEsField) {
            return new UnsupportedEsField(field.getName(), List.of(DataType.UNSUPPORTED.typeName()), null, properties);
        }
        return new EsField(field.getName(), field.getDataType(), properties, false, EsField.TimeSeriesFieldType.NONE);
    }

    private static IllegalArgumentException conflict(String column, String name) {
        return new IllegalArgumentException("the element of [" + column + "] has more than one field [" + name + "]");
    }
}
