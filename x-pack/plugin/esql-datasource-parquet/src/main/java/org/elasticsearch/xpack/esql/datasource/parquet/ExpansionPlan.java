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
import org.elasticsearch.common.time.DateFormatter;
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
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Where one Parquet file holds an expanded list: the column each requested child is read from, and the column whose levels say
 * where rows and elements start.
 *
 * @param column          the list's name
 * @param elementDefLevel the definition level from which an entry is an element
 * @param elementOptional whether an element can be null; its entries are then one level below {@code elementDefLevel}
 * @param fields          one per requested child, in the order of the request
 * @param reference       the narrowest child that is read, or another column of the element when none is
 * @param innerListDefLevel the definition level from which a list inside the element, that {@code reference} is in, has an
 *                        entry; 0 when it is in none
 * @param sharedStructs   the structs of the element that two children read are both in
 */
record ExpansionPlan(
    String column,
    int elementDefLevel,
    boolean elementOptional,
    List<Field> fields,
    ColumnInfo reference,
    int innerListDefLevel,
    List<SharedStruct> sharedStructs
) {

    /**
     * One requested child.
     *
     * @param name as a projection names it
     * @param info {@code null} when the child is null in every element
     */
    record Field(String name, @Nullable ColumnInfo info) {}

    /**
     * Two children that are read from the same struct of the element, which can be null: the innermost one that both are
     * in. Their columns say the same of it, and of every struct around it, in a file that is not damaged.
     *
     * @param name     the struct's name
     * @param first    the index in {@link #fields} of one child
     * @param second   the index of the other
     * @param defLevel the definition level from which an entry has the struct
     */
    record SharedStruct(String name, int first, int second, int defLevel) {}

    /**
     * The definition level of the innermost struct the child at {@code slot} of {@link #fields} shares with another, or the
     * element's when it shares none.
     */
    int structDefLevel(int slot) {
        int level = elementDefLevel;
        for (SharedStruct shared : sharedStructs) {
            if (shared.first() == slot || shared.second() == slot) {
                level = Math.max(level, shared.defLevel());
            }
        }
        return level;
    }

    /**
     * What a file has of the request.
     *
     * @param plan           {@code null} when the file has no such list of structs, so that no row has elements
     * @param childrenInFile the children that the file has, at whatever type, or all when it has the list in another shape
     * @param nullReasons    why the list, or a child, reads as null although the file has it
     * @param unconvertible  the children with a declared type that the file's type cannot be converted to, which the error
     *                       mode of the read decides, as it does for a column outside the list
     */
    record Resolved(@Nullable ExpansionPlan plan, Set<String> childrenInFile, List<String> nullReasons, List<Unconvertible> unconvertible) {
        /** Without a list to expand, or in a file that does not have it. */
        static final Resolved NONE = new Resolved(null, Set.of(), List.of(), List.of());
    }

    /** A column that the file has at a type that cannot be read as the one that is wanted. */
    record Unconvertible(String name, DataType inFile, DataType wanted, boolean declared) {}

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
     * Finds the list in {@code fileSchema}. A child follows the rules of an inferred column: it is null when the file does not
     * have it, or has it at a type that does not widen to the requested one.
     *
     * @throws IllegalArgumentException when the file has two columns with the path of one to read, or the element has no columns
     */
    static Resolved resolve(MessageType fileSchema, ExpansionRequest request, String fileLocation) {
        return resolve(fileSchema, request, fileLocation, Set.of(), Map.of());
    }

    /**
     * @param declaredTypes the names of the columns whose type the dataset declares, which may be converted in more ways
     * @param dateFormats   the date format the dataset declares for a column, by its name
     */
    static Resolved resolve(
        MessageType fileSchema,
        ExpansionRequest request,
        String fileLocation,
        Set<String> declaredTypes,
        Map<String, String> dateFormats
    ) {
        String column = request.column();
        String[] colPath = find(fileSchema, column, ExpansionPlan::isListOfStructs);
        if (colPath == null) {
            return Resolved.NONE;
        }
        Type collection = fileSchema.getType(colPath);
        // Inference describes a list's element only up to a depth.
        if (isListOfStructs(collection) == false || colPath.length + 1 > DatasetField.MAX_DEPTH) {
            return otherShape(request, describe(collection));
        }
        GroupType element = ParquetFormatReader.listElement(collection.asGroupType()).asGroupType();
        Type repeated = collection.asGroupType().getType(0);
        String[] repeatedPath = append(colPath, repeated.getName());
        if (fileSchema.getMaxRepetitionLevel(repeatedPath) != 1) {
            return otherShape(request, "a repeated list, or a list inside a repeated field");
        }
        // Two-level lists use the repeated group itself as the element.
        String[] elementPath = element == repeated ? repeatedPath : append(repeatedPath, element.getName());
        int elementDef = fileSchema.getMaxDefinitionLevel(elementPath);
        boolean elementOptional = elementDef > fileSchema.getMaxDefinitionLevel(repeatedPath);

        List<Field> fields = new ArrayList<>(request.children().size());
        Set<String> childrenInFile = new HashSet<>();
        List<String> nullReasons = new ArrayList<>();
        List<Unconvertible> unconvertible = new ArrayList<>();
        for (DatasetField child : request.children().values()) {
            String[] below = find(element, child.name().substring(column.length() + 1), ExpansionPlan::isValue);
            ColumnInfo info = null;
            if (below != null) {
                childrenInFile.add(child.name());
                String pattern = dateFormats.get(child.name());
                info = resolveField(
                    fileSchema,
                    append(elementPath, below),
                    colPath.length + 1 + below.length,
                    child,
                    declaredTypes.contains(child.name()),
                    pattern == null ? null : DateFormatter.forPattern(pattern),
                    nullReasons,
                    unconvertible
                );
            }
            fields.add(new Field(child.name(), info));
        }
        List<ColumnDescriptor> fileColumns = fileSchema.getColumns();
        ColumnInfo reference = fields.stream()
            .map(Field::info)
            .filter(Objects::nonNull)
            .min(Comparator.comparingInt(info -> widthRank(info.parquetType())))
            .orElseGet(() -> countLeaf(fileColumns, elementPath, column, fileLocation));
        List<SharedStruct> shared = sharedStructs(fileSchema, column, elementPath, fields);
        int innerList = innerListDefLevel(fileSchema, elementPath, reference.descriptor());
        ExpansionPlan plan = new ExpansionPlan(column, elementDef, elementOptional, List.copyOf(fields), reference, innerList, shared);
        checkUnambiguous(fileColumns, plan, fileLocation);
        return new Resolved(plan, Set.copyOf(childrenInFile), List.copyOf(nullReasons), List.copyOf(unconvertible));
    }

    /**
     * The structs of the element at {@code elementPath} that two of {@code fields} are both read from and that can be null.
     * With the children in the order of their paths, the ones next to each other share the most: two children further apart
     * share only structs that every pair between them shares too, so comparing each child with the next compares them all.
     */
    private static List<SharedStruct> sharedStructs(MessageType fileSchema, String column, String[] elementPath, List<Field> fields) {
        List<Integer> read = new ArrayList<>();
        for (int slot = 0; slot < fields.size(); slot++) {
            if (fields.get(slot).info() != null) {
                read.add(slot);
            }
        }
        read.sort(Comparator.comparing(slot -> fields.get(slot).info().descriptor().getPath(), Arrays::compare));
        int elementDef = fileSchema.getMaxDefinitionLevel(elementPath);
        List<SharedStruct> shared = new ArrayList<>();
        for (int i = 1; i < read.size(); i++) {
            String[] first = fields.get(read.get(i - 1)).info().descriptor().getPath();
            String[] second = fields.get(read.get(i)).info().descriptor().getPath();
            int common = Arrays.mismatch(first, second);
            // The same column read as two children has nothing to compare.
            if (common <= elementPath.length) {
                continue;
            }
            String[] struct = Arrays.copyOf(first, common);
            int defLevel = fileSchema.getMaxDefinitionLevel(struct);
            if (defLevel > elementDef) {
                String name = column + "." + String.join(".", Arrays.copyOfRange(struct, elementPath.length, common));
                shared.add(new SharedStruct(name, read.get(i - 1), read.get(i), defLevel));
            }
        }
        return List.copyOf(shared);
    }

    private static Resolved otherShape(ExpansionRequest request, String inFile) {
        String reason = DeclaredTypeCoercions.uncoercibleColumnDetail(request.column(), inFile, "a list of structs");
        return new Resolved(null, request.children().keySet(), List.of(reason), List.of());
    }

    /** The iterator keys column chunks by dotted path, so it could not tell two leaves with the same one apart. */
    private static void checkUnambiguous(List<ColumnDescriptor> fileColumns, ExpansionPlan plan, String fileLocation) {
        String path = sharedPath(fileColumns, plan.leafPaths()::contains);
        if (path != null) {
            throw refusal(plan.column(), fileLocation, "the file has two columns with the path [" + path + "]");
        }
    }

    /** A dotted path that two of {@code columns} share and that {@code used} accepts, like {@code s -> "x.y"} and {@code s -> x -> y}. */
    @Nullable
    static String sharedPath(List<ColumnDescriptor> columns, Predicate<String> used) {
        Set<String> seen = new HashSet<>();
        for (ColumnDescriptor leaf : columns) {
            String path = String.join(".", leaf.getPath());
            if (used.test(path) && seen.add(path) == false) {
                return path;
            }
        }
        return null;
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

    /**
     * The schema path of the column the flattener names {@code name}: a field that is not a struct, reached through structs only.
     * At each level the whole remaining name wins over its dotted prefixes, so {@code s.x.y} is {@code s -> "x.y"} before it is
     * {@code s -> x -> y}. Repetition on the path is the caller's to check.
     */
    @Nullable
    static String[] findColumn(GroupType group, String name) {
        return find(group, name, field -> ParquetFormatReader.isStruct(field) == false, ParquetFormatReader::isStruct);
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
        int depth,
        DatasetField requested,
        boolean declared,
        @Nullable DateFormatter dateFormatter,
        List<String> nullReasons,
        List<Unconvertible> unconvertible
    ) {
        DataType wanted = requested.dataType();
        if (wanted == DataType.UNSUPPORTED || wanted == DataType.NULL) {
            return null;
        }
        Type type = fileSchema.getType(path);
        boolean value = type.isPrimitive() && fileSchema.getMaxRepetitionLevel(path) == 1 && depth <= DatasetField.MAX_DEPTH;
        DataType fileType = value ? ParquetFormatReader.convertParquetTypeToEsql(type) : DataType.UNSUPPORTED;
        if (ParquetFormatReader.readableAs(wanted, fileType, declared) == false) {
            if (declared) {
                unconvertible.add(new Unconvertible(requested.name(), fileType, wanted, true));
            } else {
                nullReasons.add(DeclaredTypeCoercions.uncoercibleColumnDetail(requested.name(), fileType, wanted));
            }
            return null;
        }
        return ColumnInfo.of(fileSchema.getColumnDescription(path), wanted, dateFormatter);
    }

    /**
     * The definition level from which the first list or repeated field between the element and {@code leaf} has an entry,
     * or 0 when the leaf is in none. A level that goes on in that list is valid only where it has one.
     */
    private static int innerListDefLevel(MessageType fileSchema, String[] elementPath, ColumnDescriptor leaf) {
        if (leaf.getMaxRepetitionLevel() == 1) {
            return 0;
        }
        String[] path = leaf.getPath();
        for (int depth = elementPath.length + 1; depth <= path.length; depth++) {
            String[] node = Arrays.copyOf(path, depth);
            if (fileSchema.getType(node).isRepetition(Type.Repetition.REPEATED)) {
                return fileSchema.getMaxDefinitionLevel(node);
            }
        }
        throw new IllegalStateException(String.join(".", path) + " is repeated below the element with no repeated field there");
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
