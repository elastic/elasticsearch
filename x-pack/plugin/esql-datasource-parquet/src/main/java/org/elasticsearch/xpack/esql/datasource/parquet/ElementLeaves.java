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
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Finds the children of an expanded list in one file's schema: the Parquet leaf each is read from, the definition level of
 * an element, and the leaf whose levels say where rows and elements start.
 * <p>
 * A child follows the rules of a top-level column. One the file does not have is null. One the file holds at a type that
 * does not widen to the requested type is null, with a warning. A file that holds the column as anything but a list of
 * structs has no elements, with the same warning.
 */
final class ElementLeaves {

    private static final Logger logger = LogManager.getLogger(ElementLeaves.class);

    private ElementLeaves() {}

    /**
     * One requested child, named by its path below the element.
     *
     * @param info   {@code null} when the child is null in every element
     * @param inFile whether the file has the child, at whatever type
     */
    record Field(String name, @Nullable ColumnInfo info, boolean inFile) {}

    /**
     * The list as one file holds it.
     *
     * @param column          the list column's name
     * @param elementDefLevel the definition level from which an entry is an element
     * @param elementOptional whether an element can be null; its entries are then one level below {@code elementDefLevel}
     * @param fields          one per requested child, in path order
     * @param reference       the leaf whose levels give the rows and elements: the narrowest child that is read, or another
     *                        leaf of the element when none is
     */
    record Plan(String column, int elementDefLevel, boolean elementOptional, List<Field> fields, ColumnInfo reference) {

        /** Every leaf to read. */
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

        /** The dotted path of every leaf to read, as the iterator keys column chunks. */
        Set<String> leafPaths() {
            Set<String> paths = new LinkedHashSet<>();
            leaves().forEach(leaf -> paths.add(String.join(".", leaf.getPath())));
            return paths;
        }

        /** Which of {@link #fields} a projection means by {@code name}, or {@code -1} for a column outside the list. */
        int indexOf(String name) {
            for (int i = 0; i < fields.size(); i++) {
                if (name.equals(column + "." + fields.get(i).name())) {
                    return i;
                }
            }
            return -1;
        }

        /** Whether {@code name} is a requested child that the file has. */
        boolean isInFile(String name) {
            int index = indexOf(name);
            return index >= 0 && fields.get(index).inFile();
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
     * @param requested the list column, pruned to the children to read
     * @return {@code null} when the file does not have the column as a list of structs, so no row has elements
     * @throws IllegalArgumentException when the request cannot be read from any file
     */
    @Nullable
    static Plan resolve(MessageType fileSchema, DatasetField requested, String fileLocation, @Nullable Consumer<String> warningSink) {
        String column = requested.name();
        List<DatasetField> children = requestedChildren(requested, fileLocation);
        String[] colPath = find(fileSchema, column);
        if (colPath == null) {
            return null;
        }
        Type collection = fileSchema.getType(colPath);
        GroupType element = collection.isPrimitive() ? null : structElement(collection.asGroupType(), colPath.length);
        if (element == null) {
            return noElements(column, describe(collection), fileLocation, warningSink);
        }
        Type repeated = collection.asGroupType().getType(0);
        String[] repeatedPath = append(colPath, repeated.getName());
        if (fileSchema.getMaxRepetitionLevel(repeatedPath) != 1) {
            return noElements(column, "a list inside a repeated field", fileLocation, warningSink);
        }
        // Two-level lists use the repeated group itself as the element.
        String[] elementPath = element == repeated ? repeatedPath : append(repeatedPath, element.getName());
        int elementDef = fileSchema.getMaxDefinitionLevel(elementPath);
        boolean elementOptional = elementDef > fileSchema.getMaxDefinitionLevel(repeatedPath);

        Map<String, Terminal> terminals = elementFields(element, colPath.length);
        List<String> mismatches = new ArrayList<>();
        List<Field> fields = new ArrayList<>(children.size());
        for (DatasetField child : children) {
            ColumnInfo info = resolveField(fileSchema, elementPath, column, terminals, child, fileLocation, mismatches);
            fields.add(new Field(child.name(), info, isInFile(terminals, child.name())));
        }
        if (mismatches.isEmpty() == false) {
            SkipWarnings warnings = new SkipWarnings(DeclaredTypeCoercions.uncoercibleColumnsNullSummary(fileLocation), warningSink);
            mismatches.forEach(warnings::add);
            logger.warn("Children in [{}] have a type the query cannot read; returning null: {}", fileLocation, mismatches);
        }
        ColumnInfo reference = fields.stream()
            .map(Field::info)
            .filter(Objects::nonNull)
            .min(Comparator.comparingInt(info -> widthRank(info.parquetType())))
            .orElseGet(() -> countLeaf(fileSchema, elementPath, column, fileLocation));
        return new Plan(column, elementDef, elementOptional, List.copyOf(fields), reference);
    }

    /**
     * The schema path of a dotted column name. Any field on the way may have dots in its own name, so every one the name
     * starts with is tried; a field with the whole name wins. The groups that encode a list, a map or a variant are no
     * fields a name can mean.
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
        List<DatasetField> children = new ArrayList<>();
        element.leaves().forEach((path, child) -> {
            if (child.kind() != DatasetField.Kind.VALUE) {
                throw refusal(requested.name(), fileLocation, "its child [" + path + "] is a list or a map");
            }
            children.add(child.withName(path));
        });
        return children;
    }

    /** Whether the element has a field, or a struct of fields, named {@code child}. */
    private static boolean isInFile(Map<String, Terminal> terminals, String child) {
        return terminals.containsKey(child) || terminals.keySet().stream().anyMatch(other -> other.startsWith(child + "."));
    }

    /** How one child is read, or {@code null} when it is null in every element. */
    @Nullable
    private static ColumnInfo resolveField(
        MessageType fileSchema,
        String[] elementPath,
        String column,
        Map<String, Terminal> terminals,
        DatasetField requested,
        String fileLocation,
        List<String> mismatches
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
            if (isInFile(terminals, name)) {
                mismatches.add(DeclaredTypeCoercions.uncoercibleColumnDetail(column + "." + name, DataType.UNSUPPORTED, wanted));
            }
            return null;
        }
        DataType fileType = terminal.typed() ? ParquetFormatReader.convertParquetTypeToEsql(terminal.type()) : DataType.UNSUPPORTED;
        if (ParquetFormatReader.plannerTypeCompatibleWithFileDerivedType(wanted, fileType) == false) {
            mismatches.add(DeclaredTypeCoercions.uncoercibleColumnDetail(column + "." + name, fileType, wanted));
            return null;
        }
        return leafInfo(fileSchema.getColumnDescription(append(elementPath, terminal.pathBelowElement())), wanted);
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
     * @return the fields in schema order; a name that two of them share has a {@code null} value
     */
    static Map<String, Terminal> elementFields(GroupType element, int listDepth) {
        Map<String, Terminal> out = new LinkedHashMap<>();
        for (Type field : element.getFields()) {
            // The list is at listDepth and its element one below, so the element's fields are two below.
            collect(field, field.getName(), new String[] { field.getName() }, listDepth + 2, out);
        }
        return out;
    }

    private static void collect(Type field, String name, String[] path, int depth, Map<String, Terminal> out) {
        boolean withinDepth = depth <= DatasetField.MAX_DEPTH;
        boolean single = field.isRepetition(Type.Repetition.REPEATED) == false;
        if (withinDepth && single && field.isPrimitive() == false && isDescribedStruct(field.asGroupType())) {
            for (Type child : field.asGroupType().getFields()) {
                collect(child, name + "." + child.getName(), append(path, child.getName()), depth + 1, out);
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
    private static ColumnInfo countLeaf(MessageType fileSchema, String[] elementPath, String column, String fileLocation) {
        ColumnDescriptor best = fileSchema.getColumns()
            .stream()
            .filter(desc -> isBelow(desc.getPath(), elementPath))
            .min(
                Comparator.comparingInt(ColumnDescriptor::getMaxRepetitionLevel)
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

    @Nullable
    private static Plan noElements(String column, String inFile, String fileLocation, @Nullable Consumer<String> warningSink) {
        logger.warn(
            "Column [{}] in [{}] is [{}] in the file, [a list of structs] in the query; returning null",
            column,
            fileLocation,
            inFile
        );
        new SkipWarnings(DeclaredTypeCoercions.uncoercibleColumnsNullSummary(fileLocation), warningSink).add(
            "column [" + column + "]: [" + inFile + "] in the file, [a list of structs] in the query"
        );
        return null;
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
