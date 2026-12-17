/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Where one Parquet file holds an expanded list, and the lists expanded inside its elements: the column each requested child is
 * read from, and the column whose levels say where rows and elements start.
 *
 * @param column    the outermost list's name
 * @param steps     the lists of the request that the file has, outermost first; never empty
 * @param fields    one per requested child, the children of an outer list before those of the list inside it
 * @param reference the narrowest child of the innermost step that is read, or another column of its element when none is
 */
record ExpansionPlan(String column, List<Step> steps, List<Field> fields, ColumnInfo reference) {

    /**
     * One expanded list.
     *
     * @param column          the list's name
     * @param depth           how many lists of the chain an element of this one is in, itself included, which is the
     *                        repetition level of a value of its element
     * @param elementDefLevel the definition level from which an entry is an element
     * @param elementOptional whether an element can be null; its entries are then one level below {@code elementDefLevel}
     */
    record Step(String column, int depth, int elementDefLevel, boolean elementOptional) {}

    /**
     * One requested child.
     *
     * @param name as a projection names it
     * @param step the index in {@link #steps} of the list whose element holds it, or of the innermost step when the file
     *             does not have its list
     * @param info {@code null} when the child is null in every element
     */
    record Field(String name, int step, @Nullable ColumnInfo info) {}

    /** The last list of the chain that the file has, whose entries are the output rows. */
    Step innermost() {
        return steps.getLast();
    }

    /** {@link Step#elementDefLevel} of the innermost step. */
    int elementDefLevel() {
        return innermost().elementDefLevel();
    }

    /**
     * What a file has of the request.
     *
     * @param plan           {@code null} when the file has no such list of structs, so that no row has elements
     * @param childrenInFile the children that the file has, at whatever type, or all when it has the list in another shape
     * @param nullReasons    why the list, or a child, reads as null although the file has it
     */
    record Resolved(@Nullable ExpansionPlan plan, Set<String> childrenInFile, List<String> nullReasons) {
        /** Without a list to expand, or in a file that does not have it. */
        static final Resolved NONE = new Resolved(null, Set.of(), List.of());
    }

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

    /**
     * Finds the lists of the chain in {@code fileSchema}, each in the element of the one before. The chain ends at the first
     * list the file does not have, or has in another shape: the children from there on are null in every row, and the rows
     * are the elements of the last list found. A child follows the rules of an inferred column: it is null when the file does
     * not have it, or has it at a type that does not widen to the requested one.
     *
     * @throws IllegalArgumentException when the file has two columns with the path of one to read, or the element has no columns
     */
    static Resolved resolve(MessageType fileSchema, ExpansionRequest request, String fileLocation) {
        List<Step> steps = new ArrayList<>();
        List<Field> fields = new ArrayList<>(request.allChildren().size());
        Set<String> childrenInFile = new HashSet<>();
        List<String> nullReasons = new ArrayList<>();
        // Where the next list is looked for: the file, then the element of the list before.
        GroupType scope = fileSchema;
        String[] scopePath = new String[0];
        String scopeName = null;
        // The depth of that element as inference counts it, which describes fields only up to a depth.
        int describedDepth = 0;
        for (ExpansionRequest list = request; list != null; list = list.inner()) {
            String column = list.column();
            int listDepth = steps.size() + 1;
            String[] below = find(
                scope,
                scopeName == null ? column : column.substring(scopeName.length() + 1),
                ExpansionPlan::isListOfStructs
            );
            int elementDepth = below == null ? 0 : describedDepth + below.length + 1;
            String otherShape = below == null ? null : otherShape(fileSchema, append(scopePath, below), elementDepth, listDepth);
            if (below == null || otherShape != null) {
                if (otherShape != null) {
                    nullReasons.add(DeclaredTypeCoercions.uncoercibleColumnDetail(column, otherShape, "a list of structs"));
                    childrenInFile.addAll(list.allChildren().keySet());
                }
                int found = steps.size() - 1;
                list.allChildren().keySet().forEach(name -> fields.add(new Field(name, found, null)));
                break;
            }
            String[] listPath = append(scopePath, below);
            GroupType collection = fileSchema.getType(listPath).asGroupType();
            GroupType element = ParquetFormatReader.listElement(collection).asGroupType();
            Type repeated = collection.getType(0);
            String[] repeatedPath = append(listPath, repeated.getName());
            // Two-level lists use the repeated group itself as the element.
            String[] elementPath = element == repeated ? repeatedPath : append(repeatedPath, element.getName());
            int elementDef = fileSchema.getMaxDefinitionLevel(elementPath);
            Step step = new Step(column, listDepth, elementDef, elementDef > fileSchema.getMaxDefinitionLevel(repeatedPath));
            for (DatasetField child : list.children().values()) {
                String[] childPath = find(element, child.name().substring(column.length() + 1), ExpansionPlan::isValue);
                ColumnInfo info = null;
                if (childPath != null) {
                    childrenInFile.add(child.name());
                    info = resolveField(
                        fileSchema,
                        append(elementPath, childPath),
                        step,
                        elementDepth + childPath.length,
                        child,
                        nullReasons
                    );
                }
                fields.add(new Field(child.name(), steps.size(), info));
            }
            steps.add(step);
            scope = element;
            scopePath = elementPath;
            scopeName = column;
            describedDepth = elementDepth;
        }
        if (steps.isEmpty()) {
            return nullReasons.isEmpty() ? Resolved.NONE : new Resolved(null, Set.copyOf(childrenInFile), List.copyOf(nullReasons));
        }
        int innermost = steps.size() - 1;
        String[] elementPath = scopePath;
        List<ColumnDescriptor> fileColumns = fileSchema.getColumns();
        ColumnInfo reference = fields.stream()
            .filter(field -> field.step() == innermost)
            .map(Field::info)
            .filter(Objects::nonNull)
            .min(Comparator.comparingInt(info -> widthRank(info.parquetType())))
            .orElseGet(() -> countLeaf(fileColumns, elementPath, steps.getLast().column(), fileLocation));
        ExpansionPlan plan = new ExpansionPlan(request.column(), List.copyOf(steps), List.copyOf(fields), reference);
        checkUnambiguous(fileColumns, plan, fileLocation);
        return new Resolved(plan, Set.copyOf(childrenInFile), List.copyOf(nullReasons));
    }

    /**
     * What the file holds at {@code listPath} when that is not a list of structs to expand as the list number {@code listDepth}
     * of a chain, or {@code null} when it is one.
     *
     * @param elementDepth the depth of the list's element as inference counts it
     */
    @Nullable
    private static String otherShape(MessageType fileSchema, String[] listPath, int elementDepth, int listDepth) {
        Type collection = fileSchema.getType(listPath);
        // Inference describes a list's element only up to a depth.
        if (isListOfStructs(collection) == false || elementDepth > DatasetField.MAX_DEPTH) {
            return describe(collection);
        }
        String[] repeatedPath = append(listPath, collection.asGroupType().getType(0).getName());
        if (fileSchema.getMaxRepetitionLevel(repeatedPath) != listDepth) {
            return "a repeated list, or a list inside a repeated field";
        }
        return null;
    }

    /** The iterator keys column chunks by dotted path, so it could not tell two leaves with the same one apart. */
    private static void checkUnambiguous(List<ColumnDescriptor> fileColumns, ExpansionPlan plan, String fileLocation) {
        Set<String> paths = plan.leafPaths();
        Set<String> seen = new HashSet<>();
        for (ColumnDescriptor leaf : fileColumns) {
            String path = String.join(".", leaf.getPath());
            if (paths.contains(path) && seen.add(path) == false) {
                throw refusal(plan.column(), fileLocation, "the file has two columns with the path [" + path + "]");
            }
        }
    }

    /**
     * The schema path of a dotted name. A field can have dots in its own name, so each part of the name that ends at a dot is
     * tried, the whole name first, and several fields can fit. One that is {@code wanted} and in no repeated field is taken
     * before any other.
     */
    @Nullable
    static String[] find(GroupType group, String name, Predicate<Type> wanted) {
        String[] path = find(group, name, wanted, field -> ParquetFormatReader.isStruct(field) && ParquetFormatReader.single(field));
        return path != null ? path : find(group, name, field -> true, ParquetFormatReader::isStruct);
    }

    /** @param through which fields to look into; never the groups that encode a list, a map or a variant */
    @Nullable
    private static String[] find(GroupType group, String name, Predicate<Type> wanted, Predicate<Type> through) {
        if (group.containsField(name) && wanted.test(group.getType(name))) {
            return new String[] { name };
        }
        for (int dot = name.indexOf('.'); dot >= 0; dot = name.indexOf('.', dot + 1)) {
            String prefix = name.substring(0, dot);
            if (group.containsField(prefix) && through.test(group.getType(prefix))) {
                String[] below = find(group.getType(prefix).asGroupType(), name.substring(dot + 1), wanted, through);
                if (below != null) {
                    return append(new String[] { prefix }, below);
                }
            }
        }
        return null;
    }

    /**
     * Whether {@code name} is, in this file, a field of the element of {@code list} and not a value outside it. A name the file
     * does not have at all is neither: it is a missing column like any other.
     */
    static boolean isChildInFile(MessageType fileSchema, String list, String name) {
        if (name.startsWith(list + ".") == false || find(fileSchema, name, Type::isPrimitive) != null) {
            return false;
        }
        String[] listPath = listOfStructs(fileSchema, list);
        if (listPath == null) {
            return false;
        }
        GroupType element = ParquetFormatReader.listElement(fileSchema.getType(listPath).asGroupType()).asGroupType();
        return find(element, name.substring(list.length() + 1), field -> true) != null;
    }

    /**
     * Whether a condition on {@code name} is on what the read turns into rows: a name the request produces, whatever the
     * file holds, or a column of the list's elements in this file. A reader cannot apply such a condition to file rows.
     */
    static boolean isOfExpandedList(MessageType fileSchema, ExpansionRequest request, String name) {
        return request.produces(name) || isChildInFile(fileSchema, request.column(), name);
    }

    /**
     * As above, for a column that a filter in Parquet's own form names by its path in the file. Every path below the list
     * counts, as such a filter can only name a column the file has.
     */
    static boolean isOfExpandedList(MessageType fileSchema, ExpansionRequest request, ColumnPath column) {
        if (request.produces(column.toDotString())) {
            return true;
        }
        String[] list = listOfStructs(fileSchema, request.column());
        return list != null && isBelow(column.toArray(), list);
    }

    /** The path of {@code list} in this file when it is a list of structs there, and {@code null} when it is not. */
    private static String[] listOfStructs(MessageType fileSchema, String list) {
        String[] path = find(fileSchema, list, ExpansionPlan::isListOfStructs);
        return path != null && isListOfStructs(fileSchema.getType(path)) ? path : null;
    }

    static boolean isListOfStructs(Type field) {
        Type element = field.isPrimitive() ? null : ParquetFormatReader.listElement(field.asGroupType());
        return element != null && ParquetFormatReader.isStruct(element);
    }

    private static boolean isValue(Type field) {
        return field.isPrimitive() && ParquetFormatReader.single(field);
    }

    /** How the child at {@code path} is read, or {@code null} when it is null in every element. */
    @Nullable
    private static ColumnInfo resolveField(
        MessageType fileSchema,
        String[] path,
        Step step,
        int depth,
        DatasetField requested,
        List<String> nullReasons
    ) {
        DataType wanted = requested.dataType();
        if (wanted == DataType.UNSUPPORTED || wanted == DataType.NULL) {
            return null;
        }
        Type type = fileSchema.getType(path);
        boolean value = type.isPrimitive() && fileSchema.getMaxRepetitionLevel(path) == step.depth() && depth <= DatasetField.MAX_DEPTH;
        DataType fileType = value ? ParquetFormatReader.convertParquetTypeToEsql(type) : DataType.UNSUPPORTED;
        if (ParquetFormatReader.plannerTypeCompatibleWithFileDerivedType(wanted, fileType) == false) {
            nullReasons.add(DeclaredTypeCoercions.uncoercibleColumnDetail(requested.name(), fileType, wanted));
            return null;
        }
        return ColumnInfo.of(fileSchema.getColumnDescription(path), wanted, null);
    }

    /**
     * The leaf to take levels from when no child is read. Every leaf of the element has an entry per element, so prefer one
     * outside an inner list, then the narrowest.
     */
    private static ColumnInfo countLeaf(List<ColumnDescriptor> fileColumns, String[] elementPath, String column, String fileLocation) {
        List<ColumnDescriptor> below = fileColumns.stream().filter(desc -> isBelow(desc.getPath(), elementPath)).toList();
        if (below.isEmpty()) {
            throw refusal(column, fileLocation, "its element has no columns");
        }
        // The reader finds a column by its dotted path, so one that shares its path with another cannot be read.
        Set<String> seen = new HashSet<>();
        Set<String> shared = new HashSet<>();
        for (ColumnDescriptor leaf : fileColumns) {
            String path = String.join(".", leaf.getPath());
            if (seen.add(path) == false) {
                shared.add(path);
            }
        }
        ColumnDescriptor best = below.stream()
            .filter(desc -> shared.contains(String.join(".", desc.getPath())) == false)
            .min(
                Comparator.comparingInt(ColumnDescriptor::getMaxRepetitionLevel)
                    .thenComparingInt(desc -> widthRank(desc.getPrimitiveType().getPrimitiveTypeName()))
            )
            .orElseThrow(
                () -> refusal(
                    column,
                    fileLocation,
                    "the file has two columns with the path [" + String.join(".", below.get(0).getPath()) + "]"
                )
            );
        return ColumnInfo.of(best, ParquetFormatReader.convertParquetTypeToEsql(best.getPrimitiveType()), null);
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

    private static IllegalArgumentException refusal(String column, String fileLocation, String why) {
        return new IllegalArgumentException("Cannot expand [" + column + "] in [" + fileLocation + "]: " + why);
    }

    private static String[] append(String[] path, String... more) {
        String[] out = Arrays.copyOf(path, path.length + more.length);
        System.arraycopy(more, 0, out, path.length, more.length);
        return out;
    }
}
