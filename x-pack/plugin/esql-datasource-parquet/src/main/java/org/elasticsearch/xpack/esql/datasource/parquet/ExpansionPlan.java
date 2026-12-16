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
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Where one Parquet file holds an expanded list: the column each requested child is read from, and the column whose levels say
 * where rows and elements start.
 *
 * @param column          the list's name
 * @param elementDefLevel the definition level from which an entry is an element
 * @param elementOptional whether an element can be null; its entries are then one level below {@code elementDefLevel}
 * @param fields          one per requested child, in path order
 * @param reference       the narrowest child that is read, or another column of the element when none is
 */
record ExpansionPlan(String column, int elementDefLevel, boolean elementOptional, List<Field> fields, ColumnInfo reference) {

    /**
     * One requested child, named by its path below the element.
     *
     * @param info   {@code null} when the child is null in every element
     * @param inFile whether the file has the child, at whatever type
     */
    record Field(String name, @Nullable ColumnInfo info, boolean inFile) {}

    /**
     * What a file has of the request.
     *
     * @param plan        {@code null} when the file has no such list of structs, so that no row has elements
     * @param nullReasons why the list, or a child, reads as null although the file has it
     */
    record Resolved(@Nullable ExpansionPlan plan, List<String> nullReasons) {
        /** Whether the file has the child a projection calls {@code name}, or has the list in another shape. */
        boolean isInFile(String name) {
            return plan == null ? nullReasons.isEmpty() == false : plan.isInFile(name);
        }
    }

    /**
     * One field of the element as the file holds it.
     *
     * @param typed whether inference gives it a type of its own rather than {@link DataType#UNSUPPORTED}
     */
    record Terminal(Type type, String[] pathBelowElement, boolean typed) {}

    /** Every column to read. */
    Set<ColumnDescriptor> leaves() {
        Set<ColumnDescriptor> leaves = new LinkedHashSet<>();
        for (Field field : fields) {
            if (field.info() != null) {
                leaves.add(field.info().descriptor());
            }
        }
        leaves.add(reference.descriptor());
        return leaves;
    }

    /** The dotted path of every column to read, as the iterator keys column chunks. */
    Set<String> leafPaths() {
        Set<String> paths = new LinkedHashSet<>();
        leaves().forEach(leaf -> paths.add(String.join(".", leaf.getPath())));
        return paths;
    }

    /** Which of {@link #fields} a projection calls {@code name}, negative for any other column. */
    int indexOf(String name) {
        if (name.startsWith(column + ".") == false) {
            return -1;
        }
        Field child = new Field(name.substring(column.length() + 1), null, false);
        return Collections.binarySearch(fields, child, Comparator.comparing(Field::name));
    }

    private boolean isInFile(String name) {
        int index = indexOf(name);
        return index >= 0 && fields.get(index).inFile();
    }

    /**
     * Finds the list in {@code fileSchema}. A child follows the rules of an inferred column: it is null when the file does not
     * have it, or has it at a type that does not widen to the requested one.
     *
     * @param requested the list and the children to read
     * @throws IllegalArgumentException when the request is not for values of a list of structs, or a name in it or in the file
     *                                  is ambiguous, or the element has no columns
     */
    static Resolved resolve(MessageType fileSchema, DatasetField requested, String fileLocation) {
        List<String> nullReasons = new ArrayList<>();
        return new Resolved(resolve(fileSchema, requested, fileLocation, nullReasons), nullReasons);
    }

    @Nullable
    private static ExpansionPlan resolve(MessageType fileSchema, DatasetField requested, String fileLocation, List<String> nullReasons) {
        String column = requested.name();
        List<DatasetField> children = requestedChildren(requested, fileLocation);
        String[] colPath = find(fileSchema, column);
        if (colPath == null) {
            return null;
        }
        Type collection = fileSchema.getType(colPath);
        GroupType element = collection.isPrimitive() ? null : structElement(collection.asGroupType(), colPath.length);
        if (element == null) {
            nullReasons.add(notAListOfStructs(column, describe(collection)));
            return null;
        }
        Type repeated = collection.asGroupType().getType(0);
        String[] repeatedPath = append(colPath, repeated.getName());
        if (fileSchema.getMaxRepetitionLevel(repeatedPath) != 1) {
            nullReasons.add(notAListOfStructs(column, "a repeated list, or a list inside a repeated field"));
            return null;
        }
        // Two-level lists use the repeated group itself as the element.
        String[] elementPath = element == repeated ? repeatedPath : append(repeatedPath, element.getName());
        int elementDef = fileSchema.getMaxDefinitionLevel(elementPath);
        boolean elementOptional = elementDef > fileSchema.getMaxDefinitionLevel(repeatedPath);

        Set<String> structs = new HashSet<>();
        Map<String, Terminal> terminals = elementFields(element, colPath.length, structs);
        List<Field> fields = new ArrayList<>(children.size());
        for (DatasetField child : children) {
            ColumnInfo info = resolveField(fileSchema, elementPath, column, terminals, structs, child, fileLocation, nullReasons);
            fields.add(new Field(child.name(), info, terminals.containsKey(child.name()) || structs.contains(child.name())));
        }
        List<ColumnDescriptor> fileColumns = fileSchema.getColumns();
        ColumnInfo reference = fields.stream()
            .map(Field::info)
            .filter(Objects::nonNull)
            .min(Comparator.comparingInt(info -> widthRank(info.parquetType())))
            .orElseGet(() -> countLeaf(fileColumns, elementPath, column, fileLocation));
        ExpansionPlan plan = new ExpansionPlan(column, elementDef, elementOptional, List.copyOf(fields), reference);
        checkUnambiguous(fileColumns, plan, fileLocation);
        return plan;
    }

    /** The iterator keys column chunks by dotted path, so it could not tell two leaves with the same one apart. */
    private static void checkUnambiguous(List<ColumnDescriptor> fileColumns, ExpansionPlan plan, String fileLocation) {
        Set<ColumnDescriptor> leaves = plan.leaves();
        Set<String> paths = plan.leafPaths();
        for (ColumnDescriptor leaf : fileColumns) {
            String path = String.join(".", leaf.getPath());
            if (paths.contains(path) && leaves.contains(leaf) == false) {
                throw refusal(plan.column(), fileLocation, "the file has two columns with the path [" + path + "]");
            }
        }
    }

    /**
     * The schema path of a dotted column name. A field can have dots in its own name, so every field the name starts with is
     * tried. A name does not go through the groups that encode a list, a map or a variant.
     */
    @Nullable
    static String[] find(GroupType group, String name) {
        if (group.containsField(name)) {
            return new String[] { name };
        }
        for (Type field : group.getFields()) {
            if (field.isPrimitive() == false
                && name.startsWith(field.getName() + ".")
                && ParquetFormatReader.isListMapOrVariant(field.asGroupType()) == false) {
                String[] below = find(field.asGroupType(), name.substring(field.getName().length() + 1));
                if (below != null) {
                    return append(new String[] { field.getName() }, below);
                }
            }
        }
        return null;
    }

    /** The requested children in path order, each named by its path below the element. */
    private static List<DatasetField> requestedChildren(DatasetField requested, String fileLocation) {
        DatasetField element = requested.element();
        if (element == null || element.kind() != DatasetField.Kind.STRUCT) {
            throw refusal(requested.name(), fileLocation, "only a list of structs can be expanded");
        }
        Map<String, DatasetField> leaves;
        try {
            leaves = element.leaves();
        } catch (IllegalArgumentException e) {
            throw refusal(requested.name(), fileLocation, e.getMessage());
        }
        List<DatasetField> children = new ArrayList<>();
        leaves.forEach((path, child) -> {
            if (child.kind() != DatasetField.Kind.VALUE) {
                throw refusal(requested.name(), fileLocation, "its child [" + path + "] is a list or a map");
            }
            children.add(child.withName(path));
        });
        return children;
    }

    /** How one child is read, or {@code null} when it is null in every element. */
    @Nullable
    private static ColumnInfo resolveField(
        MessageType fileSchema,
        String[] elementPath,
        String column,
        Map<String, Terminal> terminals,
        Set<String> structs,
        DatasetField requested,
        String fileLocation,
        List<String> nullReasons
    ) {
        String name = requested.name();
        DataType wanted = requested.dataType();
        if (wanted == DataType.UNSUPPORTED || wanted == DataType.NULL) {
            return null;
        }
        Terminal terminal = terminals.get(name);
        if (terminal == null) {
            if (terminals.containsKey(name)) {
                throw refusal(column, fileLocation, "two of its children have the name [" + name + "]");
            }
            if (structs.contains(name)) {
                nullReasons.add(DeclaredTypeCoercions.uncoercibleColumnDetail(column + "." + name, DataType.UNSUPPORTED, wanted));
            }
            return null;
        }
        DataType fileType = terminal.typed() ? ParquetFormatReader.convertParquetTypeToEsql(terminal.type()) : DataType.UNSUPPORTED;
        if (ParquetFormatReader.plannerTypeCompatibleWithFileDerivedType(wanted, fileType) == false) {
            nullReasons.add(DeclaredTypeCoercions.uncoercibleColumnDetail(column + "." + name, fileType, wanted));
            return null;
        }
        return leafInfo(fileSchema.getColumnDescription(append(elementPath, terminal.pathBelowElement())), wanted);
    }

    /**
     * The element of {@code list}, or {@code null} unless inference ({@code ParquetFormatReader.describe}) describes it as a
     * struct.
     *
     * @param listDepth the depth of the list, {@code 1} for a top-level field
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
     * The element's fields by their dotted name below the element, going through structs only. It types exactly the fields that
     * inference ({@code ParquetFormatReader.describe}) types; a repeated field, a list or a map is one untyped field.
     *
     * @param listDepth the depth of the list, {@code 1} for a top-level field
     * @param structs   receives the dotted name of every struct gone through
     * @return the fields in schema order; a name that two of them share has a {@code null} value
     */
    static Map<String, Terminal> elementFields(GroupType element, int listDepth, Set<String> structs) {
        Map<String, Terminal> out = new LinkedHashMap<>();
        for (Type field : element.getFields()) {
            // The list is at listDepth and its element one below, so the element's fields are two below.
            collect(field, field.getName(), new String[] { field.getName() }, listDepth + 2, out, structs);
        }
        return out;
    }

    private static void collect(Type field, String name, String[] path, int depth, Map<String, Terminal> out, Set<String> structs) {
        boolean withinDepth = depth <= DatasetField.MAX_DEPTH;
        boolean single = field.isRepetition(Type.Repetition.REPEATED) == false;
        if (withinDepth && single && field.isPrimitive() == false && isDescribedStruct(field.asGroupType())) {
            structs.add(name);
            for (Type child : field.asGroupType().getFields()) {
                collect(child, name + "." + child.getName(), append(path, child.getName()), depth + 1, out, structs);
            }
            return;
        }
        boolean taken = out.containsKey(name);
        out.put(name, taken ? null : new Terminal(field, path, withinDepth && single && field.isPrimitive()));
    }

    /**
     * The leaf to take levels from when no child is read. Every leaf of the element has an entry per element, so prefer one
     * outside an inner list, then the narrowest.
     */
    private static ColumnInfo countLeaf(List<ColumnDescriptor> fileColumns, String[] elementPath, String column, String fileLocation) {
        ColumnDescriptor best = fileColumns.stream()
            .filter(desc -> isBelow(desc.getPath(), elementPath))
            .min(
                Comparator.comparingInt(ColumnDescriptor::getMaxRepetitionLevel)
                    .thenComparingInt(desc -> widthRank(desc.getPrimitiveType().getPrimitiveTypeName()))
            )
            .orElseThrow(() -> refusal(column, fileLocation, "its element has no columns"));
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

    /** As {@code ParquetFormatReader.buildColumnInfos} describes a top-level column read as {@code readAs}. */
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
            return "a list whose elements cannot be read as structs";
        }
        if (logical instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation) {
            return "a map";
        }
        if (logical instanceof LogicalTypeAnnotation.VariantLogicalTypeAnnotation) {
            return "a variant";
        }
        return type.isRepetition(Type.Repetition.REPEATED) ? "a repeated field" : "a struct";
    }

    private static String notAListOfStructs(String column, String inFile) {
        return DeclaredTypeCoercions.uncoercibleColumnDetail(column, inFile, "a list of structs");
    }

    private static IllegalArgumentException refusal(String column, String fileLocation, String why) {
        return new IllegalArgumentException("Cannot expand [" + column + "] in [" + fileLocation + "]: " + why);
    }

    private static String[] append(String[] path, String... more) {
        String[] out = Arrays.copyOf(path, path.length + more.length);
        System.arraycopy(more, 0, out, path.length, more.length);
        return out;
    }
}
