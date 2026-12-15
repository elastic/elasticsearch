/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Resolves a request for a list column's elements against one file's schema: which Parquet leaf holds each requested child, at
 * which levels an element starts, and which leaf supplies the element counts when no field is read. A requested field
 * the file's element does not hold under that dotted name is absent, null in every element, including when the file
 * holds a prefix of the name with another shape (requested {@code addr.city}, the element holds {@code addr} as a
 * primitive). Every other request a file cannot answer as asked is refused here, before any I/O, with a message naming
 * the file and the user's column.
 */
final class ElementLeaves {

    private ElementLeaves() {}

    /** How a request field is read from this file. */
    enum FieldKind {
        /** Decoded from the leaf in {@link Field#info}. */
        VALUES,
        /** The file's element has no such field, so it is null in every element. */
        ABSENT,
        /** The request asks for a type nothing can read, so it is null in every element and its leaf is never read. */
        UNREAD
    }

    /** One request field; {@code info} is non-null iff {@code kind} is {@link FieldKind#VALUES}. */
    record Field(String name, FieldKind kind, @Nullable ColumnInfo info) {}

    /**
     * A request resolved against one file.
     *
     * @param column          the user's column name, as requested
     * @param elementDefLevel the definition level at and above which an entry is an element; below it the list is null or
     *                        empty, or the entry is a null element, which is not counted
     * @param listRepLevel    the repetition level at and below which an entry starts a new element; always {@code 1}
     * @param fields          one per request field, in request order
     * @param countLeaf       the leaf walked only for its levels; non-null iff no field is {@link FieldKind#VALUES}
     */
    record Plan(String column, int elementDefLevel, int listRepLevel, List<Field> fields, @Nullable ColumnInfo countLeaf) {

        /** The dotted path of every leaf the decoder walks, as the iterator keys projected column chunks. */
        Set<String> leafPaths() {
            Set<String> paths = new LinkedHashSet<>();
            for (Field field : fields) {
                if (field.info() != null) {
                    paths.add(String.join(".", field.info().descriptor().getPath()));
                }
            }
            if (countLeaf != null) {
                paths.add(String.join(".", countLeaf.descriptor().getPath()));
            }
            return paths;
        }
    }

    /**
     * One child as the file holds it.
     *
     * @param type             the field's node: a primitive when {@code typed}, otherwise the node described as unsupported
     * @param pathBelowElement the schema path from the element to {@code type}
     * @param typed            whether inference gives the field a type of its own rather than {@link DataType#UNSUPPORTED}
     */
    record Terminal(Type type, String[] pathBelowElement, boolean typed) {}

    /**
     * Resolves {@code requested}, a list column pruned to the children to read, against {@code fileSchema}.
     *
     * @return {@code null} when the file does not have the column, so no row has elements
     * @throws IllegalArgumentException when the file has the column but cannot answer the request: it is not a list of
     *                                  structs, it sits inside another repeated field, two of its children flatten
     *                                  to one name, a requested field has another type or is a decimal or float16, or
     *                                  no field is read and its element has no fields
     */
    @Nullable
    static Plan resolve(MessageType fileSchema, DatasetField requested, String fileLocation) {
        String column = requested.name();
        List<DatasetField> children = requestedChildren(requested, fileLocation);
        String[] colPath = ParquetFormatReader.resolveFieldPath(fileSchema, column);
        if (colPath == null) {
            return null;
        }
        Type collection = fileSchema.getType(colPath);
        GroupType element = collection.isPrimitive() ? null : structElement(collection.asGroupType(), colPath.length);
        if (element == null) {
            throw refusal(column, fileLocation, "the file holds it as [" + describe(collection) + "], not a list of structs");
        }
        Type repeated = collection.asGroupType().getType(0);
        String[] repeatedPath = append(colPath, repeated.getName());
        int listRep = fileSchema.getMaxRepetitionLevel(repeatedPath);
        if (listRep != 1) {
            throw refusal(column, fileLocation, "it is inside another repeated field");
        }
        // Two-level lists use the repeated group itself as the element.
        String[] elementPath = element == repeated ? repeatedPath : append(repeatedPath, element.getName());
        int elementDef = fileSchema.getMaxDefinitionLevel(elementPath);

        Map<String, Terminal> terminals = elementFields(element, colPath.length);
        if (terminals == null) {
            throw refusal(column, fileLocation, "two of its children flatten to the same name");
        }
        List<Field> fields = new ArrayList<>(children.size());
        boolean anyValues = false;
        for (DatasetField child : children) {
            Field field = resolveField(fileSchema, elementPath, column, terminals.get(child.name()), child, fileLocation);
            anyValues |= field.kind() == FieldKind.VALUES;
            fields.add(field);
        }
        ColumnInfo countLeaf = anyValues ? null : countLeaf(fileSchema, elementPath, listRep, column, fileLocation);
        return new Plan(column, elementDef, listRep, List.copyOf(fields), countLeaf);
    }

    /** The requested children in the order they are packed, each named by its path below the element. */
    private static List<DatasetField> requestedChildren(DatasetField requested, String fileLocation) {
        DatasetField element = requested.element();
        if (element == null || element.kind() != DatasetField.Kind.STRUCT) {
            throw refusal(requested.name(), fileLocation, "only the elements of a list of structs are read");
        }
        if (holdsListOrMap(element)) {
            throw refusal(requested.name(), fileLocation, "a list or a map inside an element is not read");
        }
        List<DatasetField> children = new ArrayList<>();
        element.leaves().forEach((path, child) -> children.add(child.withName(path)));
        return children;
    }

    private static boolean holdsListOrMap(DatasetField struct) {
        for (DatasetField child : struct.children().values()) {
            switch (child.kind()) {
                case LIST, MAP -> {
                    return true;
                }
                case STRUCT -> {
                    if (holdsListOrMap(child)) {
                        return true;
                    }
                }
                case VALUE -> {
                }
            }
        }
        return false;
    }

    private static Field resolveField(
        MessageType fileSchema,
        String[] elementPath,
        String column,
        @Nullable Terminal terminal,
        DatasetField requested,
        String fileLocation
    ) {
        String name = requested.name();
        DataType wanted = requested.dataType();
        if (terminal == null) {
            return new Field(name, FieldKind.ABSENT, null);
        }
        if (wanted == DataType.UNSUPPORTED || wanted == DataType.NULL) {
            return new Field(name, FieldKind.UNREAD, null);
        }
        if (terminal.typed() && isDecimalOrFloat16(terminal.type())) {
            // Inference types both as DOUBLE, but the element decode has no path for either encoding.
            throw new IllegalArgumentException(
                "Cannot read child [" + column + "." + name + "] in [" + fileLocation + "]: decimal and float16 fields are not supported"
            );
        }
        DataType fileType = terminal.typed() ? ParquetFormatReader.convertParquetTypeToEsql(terminal.type()) : DataType.UNSUPPORTED;
        DataType readAs;
        if (fileType == wanted || (DataType.isString(fileType) && DataType.isString(wanted))) {
            readAs = fileType;
        } else if (wanted == DataType.LONG && fileType == DataType.INTEGER) {
            // An INT32 field widens to the LONG another file holds it as: the decoder reads INT32 as long natively.
            readAs = DataType.LONG;
        } else {
            throw new IllegalArgumentException(
                "Cannot read child ["
                    + column
                    + "."
                    + name
                    + "] in ["
                    + fileLocation
                    + "] as ["
                    + wanted.typeName()
                    + "]: the file holds it as ["
                    + fileType.typeName()
                    + "]"
            );
        }
        return new Field(
            name,
            FieldKind.VALUES,
            leafInfo(fileSchema.getColumnDescription(append(elementPath, terminal.pathBelowElement())), readAs)
        );
    }

    private static boolean isDecimalOrFloat16(Type type) {
        LogicalTypeAnnotation logical = type.getLogicalTypeAnnotation();
        return logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
            || logical instanceof LogicalTypeAnnotation.Float16LogicalTypeAnnotation;
    }

    /**
     * The struct that inference ({@code ParquetFormatReader.describe}) describes as the element of {@code list}, or
     * {@code null} when it describes the element as anything else, or does not describe it.
     *
     * @param listDepth the depth of the list column itself, counted from {@code 1} at the schema's top-level fields
     */
    @Nullable
    static GroupType structElement(GroupType list, int listDepth) {
        Type element = ParquetFormatReader.listElement(list);
        if (element == null || element.isPrimitive() || listDepth + 1 > DatasetField.MAX_DEPTH) {
            return null;
        }
        return isDescribedStruct(element.asGroupType()) ? element.asGroupType() : null;
    }

    /** Inference leaves a struct with two fields of one name unsupported. */
    private static boolean isDescribedStruct(GroupType group) {
        if (ParquetFormatReader.isListMapOrVariant(group)) {
            return false;
        }
        Set<String> names = new HashSet<>();
        for (Type field : group.getFields()) {
            if (names.add(field.getName()) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * The element's fields keyed by their dotted name below the element. Inference describes a tree
     * ({@code ParquetFormatReader.describe}); this walk types exactly the values that tree types, under the dotted path a
     * request names each by: a struct's fields flatten into its name, and a repeated field, a list, a map, anything
     * inference leaves unsupported, or anything past {@link DatasetField#MAX_DEPTH}, is one untyped field.
     *
     * @param listDepth the depth of the list column itself, counted from {@code 1} at the schema's top-level fields
     * @return the fields in schema order, or {@code null} when two of them flatten to one name, which a request cannot
     *         tell apart
     */
    @Nullable
    static Map<String, Terminal> elementFields(GroupType element, int listDepth) {
        Map<String, Terminal> out = new LinkedHashMap<>();
        for (Type field : element.getFields()) {
            // The list is at listDepth and its element one below, so the element's fields are two below.
            if (collect(field, field.getName(), new String[] { field.getName() }, listDepth + 2, out) == false) {
                return null;
            }
        }
        return out;
    }

    private static boolean collect(Type field, String name, String[] path, int depth, Map<String, Terminal> out) {
        boolean withinDepth = depth <= DatasetField.MAX_DEPTH;
        boolean single = field.isRepetition(Type.Repetition.REPEATED) == false;
        if (withinDepth && single && field.isPrimitive() == false && isDescribedStruct(field.asGroupType())) {
            for (Type child : field.asGroupType().getFields()) {
                if (collect(child, name + "." + child.getName(), append(path, child.getName()), depth + 1, out) == false) {
                    return false;
                }
            }
            return true;
        }
        return out.putIfAbsent(name, new Terminal(field, path, withinDepth && single && field.isPrimitive())) == null;
    }

    /**
     * The leaf walked for counts when no field is decoded: any leaf under the element carries an entry per element, so
     * prefer the one with the fewest entries per element, then the narrowest values to skip, then schema order.
     */
    private static ColumnInfo countLeaf(MessageType fileSchema, String[] elementPath, int listRep, String column, String fileLocation) {
        ColumnDescriptor best = fileSchema.getColumns()
            .stream()
            .filter(desc -> isBelow(desc.getPath(), elementPath))
            .min(
                Comparator.<ColumnDescriptor>comparingInt(desc -> desc.getMaxRepetitionLevel() - listRep)
                    .thenComparingInt(desc -> widthRank(desc.getPrimitiveType().getPrimitiveTypeName()))
            )
            .orElseThrow(() -> refusal(column, fileLocation, "its element has no fields"));
        return leafInfo(best, ParquetFormatReader.convertParquetTypeToEsql(best.getPrimitiveType()));
    }

    /** Compared component by component, so a top-level name that contains dots is never mistaken for a nested path. */
    private static boolean isBelow(String[] path, String[] ancestor) {
        return path.length > ancestor.length && Arrays.equals(path, 0, ancestor.length, ancestor, 0, ancestor.length);
    }

    private static int widthRank(PrimitiveType.PrimitiveTypeName type) {
        return switch (type) {
            case BOOLEAN -> 0;
            case INT32 -> 1;
            case FLOAT -> 2;
            case INT64 -> 3;
            case DOUBLE -> 4;
            case INT96 -> 5;
            case FIXED_LEN_BYTE_ARRAY -> 6;
            case BINARY -> 7;
        };
    }

    /**
     * The leaf read as {@code readAs}, with the file's own type of the leaf as {@link ColumnInfo#fileEsqlType}, as the
     * top-level read builds it ({@code ParquetFormatReader.buildColumnInfos}); an INT32 read as LONG is a pair the decode
     * paths widen in the decode loop rather than cast afterwards.
     */
    private static ColumnInfo leafInfo(ColumnDescriptor desc, DataType readAs) {
        PrimitiveType primitive = desc.getPrimitiveType();
        return new ColumnInfo(
            desc,
            primitive.getPrimitiveTypeName(),
            readAs,
            desc.getMaxDefinitionLevel(),
            desc.getMaxRepetitionLevel(),
            primitive.getLogicalTypeAnnotation(),
            null,
            ParquetFormatReader.convertParquetTypeToEsql(primitive)
        );
    }

    /** What the file holds instead of a list of structs, in the vocabulary of ES|QL types rather than Parquet's. */
    private static String describe(Type type) {
        DataType esqlType = ParquetFormatReader.convertParquetTypeToEsql(type);
        if (esqlType != DataType.UNSUPPORTED) {
            return esqlType.typeName();
        }
        if (type.isPrimitive()) {
            return "an unsupported value";
        }
        LogicalTypeAnnotation logical = type.getLogicalTypeAnnotation();
        if (logical instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation) {
            return "a list whose elements are not structs";
        }
        if (logical instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation) {
            return "a map";
        }
        if (logical instanceof LogicalTypeAnnotation.VariantLogicalTypeAnnotation) {
            return "a variant";
        }
        return "a struct";
    }

    private static IllegalArgumentException refusal(String column, String fileLocation, String why) {
        return new IllegalArgumentException("Cannot read the elements of [" + column + "] in [" + fileLocation + "]: " + why);
    }

    private static String[] append(String[] path, String... more) {
        String[] out = Arrays.copyOf(path, path.length + more.length);
        System.arraycopy(more, 0, out, path.length, more.length);
        return out;
    }
}
