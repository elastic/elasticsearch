/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BinaryOperator;
import java.util.function.IntToLongFunction;

/**
 * What one element of a dataset's list of structs holds, as a tree of {@link EsField}s in the forms index resolution gives a
 * mapping. A dataset column carries it as {@link ReferenceAttribute#elementField()}, and this class is the only code that builds or
 * reads that tree, so the representation changes in one place.
 * <ul>
 *     <li>The root is an {@link DataType#OBJECT} field named after the column; its properties are the element's fields.</li>
 *     <li>A struct inside the element is an {@link DataType#OBJECT} field whose properties are the struct's fields.</li>
 *     <li>A list of structs inside the element is an {@link UnsupportedEsField} of the {@value #COLLECTION} type whose properties
 *     are its own element's fields, as an index's nested field would be if read as an ordinary field.</li>
 *     <li>Anything else is a value, of the type the same data has as a top-level column, unsupported where that is.</li>
 * </ul>
 * Every map in a tree is unmodifiable, so a tree can be shared between queries.
 */
public final class ElementFields {
    /** The type name of a list of structs inside an element: the mapping type of the same structure in an index. */
    public static final String COLLECTION = "nested";
    private static final int DESCRIBED_FIELDS = 20;

    private ElementFields() {}

    /** The element of the list of structs {@code column}, holding {@code fields}. */
    public static EsField element(String column, Map<String, EsField> fields) {
        return struct(column, fields);
    }

    /** A struct inside an element, holding {@code fields}. */
    public static EsField struct(String name, Map<String, EsField> fields) {
        return new EsField(name, DataType.OBJECT, freeze(fields), false, EsField.TimeSeriesFieldType.NONE);
    }

    /** A list of structs inside an element, each of whose elements holds what {@code element} does. */
    public static EsField collection(String name, EsField element) {
        return new UnsupportedEsField(name, List.of(COLLECTION), null, element.getProperties());
    }

    /** A value inside an element, of {@code type}. */
    public static EsField value(String name, DataType type) {
        return type == DataType.UNSUPPORTED
            ? new UnsupportedEsField(name, List.of(DataType.UNSUPPORTED.typeName()), null, Map.of())
            : new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE);
    }

    /** What one element of {@code column} holds, or {@code null} when the column carries no description of one. */
    @Nullable
    public static EsField of(Attribute column) {
        return column instanceof ReferenceAttribute reference ? reference.elementField() : null;
    }

    /** Whether {@code field} is a list of structs inside an element. */
    public static boolean isCollection(EsField field) {
        return field instanceof UnsupportedEsField unsupported && unsupported.getOriginalTypes().equals(List.of(COLLECTION));
    }

    /**
     * The element two sources give for one column under {@code union_by_name}, merged field by field as columns are: a field only
     * one has is kept, two values of one name get the type {@code widen} gives a column for their two types, and a struct and a
     * value of one name are one field of the value's type that still holds the struct's fields, as index resolution keeps a field
     * that another index maps as an object. A list of structs and anything else of one name follow the column rule for a list of
     * structs in one file and something else in another: the list loses its element and is an unsupported value, whose type then
     * widens with the other's.
     */
    public static EsField union(EsField a, EsField b, BinaryOperator<DataType> widen) {
        return a.equals(b) ? a : struct(a.getName(), unionFields(a.getProperties(), b.getProperties(), widen));
    }

    /** The fields of {@code element} and their types as {@code name:type} by dotted name, at most twenty, for a message. */
    public static String describe(EsField element) {
        StringBuilder out = new StringBuilder();
        int[] described = new int[2];
        describe(element.getProperties(), "", out, described);
        if (described[1] > described[0]) {
            out.append(", and ").append(described[1] - described[0]).append(" more");
        }
        return out.toString();
    }

    /**
     * As {@link #describe}, for only the fields of {@code element} that {@code other} does not hold identically, descending into a
     * struct or a list of structs that both hold, so a message about two elements names where they differ however many fields they
     * share. Empty when {@code element} holds nothing {@code other} does not.
     */
    public static String describeDifference(EsField element, EsField other) {
        return describe(struct(element.getName(), differing(element.getProperties(), other.getProperties())));
    }

    /** The fields {@code element} describes, every value and every list of structs, as a schema's width counts them. */
    public static int fieldCount(EsField element) {
        int count = 0;
        for (EsField field : element.getProperties().values()) {
            if (field.getDataType() != DataType.OBJECT) {
                count++;
            }
            count += fieldCount(field);
        }
        return count;
    }

    /** The heap that {@code field} retains, charging {@code perName} for the name of every node. */
    public static long estimatedBytes(EsField field, IntToLongFunction perName) {
        long bytes = perName.applyAsLong(field.getName().length());
        for (EsField child : field.getProperties().values()) {
            bytes += estimatedBytes(child, perName);
        }
        return bytes;
    }

    private static Map<String, EsField> differing(Map<String, EsField> fields, Map<String, EsField> others) {
        Map<String, EsField> differing = new TreeMap<>();
        for (EsField field : fields.values()) {
            EsField other = others.get(field.getName());
            if (field.equals(other)) {
                continue;
            }
            boolean sameShape = other != null
                && (isCollection(field)
                    ? isCollection(other)
                    : field.getDataType() == DataType.OBJECT && other.getDataType() == DataType.OBJECT);
            if (sameShape) {
                Map<String, EsField> children = differing(field.getProperties(), other.getProperties());
                if (children.isEmpty() == false) {
                    differing.put(
                        field.getName(),
                        isCollection(field)
                            ? new UnsupportedEsField(field.getName(), List.of(COLLECTION), null, freeze(children))
                            : struct(field.getName(), children)
                    );
                }
            } else {
                differing.put(field.getName(), field);
            }
        }
        return differing;
    }

    private static Map<String, EsField> unionFields(Map<String, EsField> a, Map<String, EsField> b, BinaryOperator<DataType> widen) {
        Map<String, EsField> merged = new TreeMap<>(a);
        for (EsField other : b.values()) {
            merged.merge(other.getName(), other, (mine, theirs) -> unionField(mine, theirs, widen));
        }
        return merged;
    }

    private static EsField unionField(EsField a, EsField b, BinaryOperator<DataType> widen) {
        if (a.equals(b)) {
            return a;
        }
        if (isCollection(a) != isCollection(b)) {
            return unionField(
                isCollection(a) ? value(a.getName(), DataType.UNSUPPORTED) : a,
                isCollection(b) ? value(b.getName(), DataType.UNSUPPORTED) : b,
                widen
            );
        }
        Map<String, EsField> fields = unionFields(a.getProperties(), b.getProperties(), widen);
        if (isCollection(a)) {
            return new UnsupportedEsField(a.getName(), List.of(COLLECTION), null, freeze(fields));
        }
        if (a.getDataType() == DataType.OBJECT && b.getDataType() == DataType.OBJECT) {
            return struct(a.getName(), fields);
        }
        DataType type = a.getDataType() == DataType.OBJECT ? b.getDataType()
            : b.getDataType() == DataType.OBJECT ? a.getDataType()
            : widen.apply(a.getDataType(), b.getDataType());
        return type == DataType.UNSUPPORTED
            ? new UnsupportedEsField(a.getName(), List.of(DataType.UNSUPPORTED.typeName()), null, freeze(fields))
            : new EsField(a.getName(), type, freeze(fields), false, EsField.TimeSeriesFieldType.NONE);
    }

    private static void describe(Map<String, EsField> fields, String prefix, StringBuilder out, int[] described) {
        for (EsField field : fields.values()) {
            String name = prefix + field.getName();
            if (field.getDataType() != DataType.OBJECT) {
                described[1]++;
                if (described[0] < DESCRIBED_FIELDS) {
                    described[0]++;
                    if (out.isEmpty() == false) {
                        out.append(", ");
                    }
                    out.append(name).append(':').append(typeName(field));
                    if (isCollection(field)) {
                        out.append('[').append(describe(field)).append(']');
                        continue;
                    }
                }
            }
            describe(field.getProperties(), name + ".", out, described);
        }
    }

    private static String typeName(EsField field) {
        return isCollection(field) ? COLLECTION : field.getDataType().typeName();
    }

    private static Map<String, EsField> freeze(Map<String, EsField> fields) {
        return fields.isEmpty() ? Map.of() : Collections.unmodifiableMap(new TreeMap<>(fields));
    }
}
