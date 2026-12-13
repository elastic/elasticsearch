/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.planner.Layout;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * PROTOTYPE, THROWAWAY. Decides, for one row group, which rows hold a list element that satisfies each nested predicate. It reads
 * only the leaves the predicates name, takes the elements of each row from the repetition and definition levels, evaluates the
 * body over all elements of the row group in one page and ORs the answers per row.
 */
final class ParquetNestedMaskBuilder implements Releasable {
    private record ListLayout(int slotDefinition, ColumnDescriptor structure, List<ColumnDescriptor> leaves) {
        /**
         * The leaf to take the list's structure from. Every leaf that repeats only with the list holds the same repetition levels, and
         * tells whether a slot exists by the same definition level, so a leaf the body reads anyway saves reading another one.
         */
        ColumnDescriptor structureSource() {
            for (ColumnDescriptor leaf : leaves) {
                if (leaf != null) {
                    return leaf;
                }
            }
            return structure;
        }
    }

    private final List<ParquetNestedFilter.Conjunct> conjuncts;
    private final BlockFactory blockFactory;
    private final DriverContext driverContext;
    private final List<ExpressionEvaluator> evaluators = new ArrayList<>();
    private final List<ListLayout> layouts = new ArrayList<>();
    private MessageType requestedSchema;

    private final List<String> columns;

    ParquetNestedMaskBuilder(ParquetNestedFilter filter, BlockFactory blockFactory) {
        this.conjuncts = filter.conjuncts();
        this.columns = filter.columns();
        this.blockFactory = blockFactory;
        this.driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
    }

    /** The names of the computed columns, in the order of {@link Masks#columns()}. */
    List<String> columns() {
        return columns;
    }

    /** The leaves {@link #bind} found in the file, as a schema; only valid after {@link #bind}. */
    MessageType requestedSchema() {
        return requestedSchema;
    }

    MessageType bind(MessageType fileSchema) {
        List<String[]> needed = new ArrayList<>();
        for (ParquetNestedFilter.Conjunct conjunct : conjuncts) {
            NestedPredicate predicate = conjunct.predicate();
            ListLayout layout = resolve(fileSchema, predicate);
            layouts.add(layout);
            if (layout != null) {
                needed.add(layout.structureSource().getPath());
                for (ColumnDescriptor leaf : layout.leaves()) {
                    if (leaf != null) {
                        needed.add(leaf.getPath());
                    }
                }
            }
            Layout channels = new Layout.Builder().append(predicate.inputs()).build();
            evaluators.add(EvalMapper.toEvaluator(FoldContext.small(), predicate.body(), channels).get(driverContext));
        }
        requestedSchema = new MessageType(fileSchema.getName(), prune(fileSchema, needed, 0));
        return requestedSchema;
    }

    record Masks(boolean[] survivors, List<boolean[]> columns) {}

    Masks mask(PageReadStore rowGroup, String createdBy) {
        int rows = Math.toIntExact(rowGroup.getRowCount());
        ColumnReadStoreImpl store = new ColumnReadStoreImpl(
            rowGroup,
            new ParquetColumnDecoding.NoOpGroupConverter(requestedSchema),
            requestedSchema,
            createdBy != null ? createdBy : ""
        );
        Map<String, DataType> types = new LinkedHashMap<>();
        Map<String, ColumnDescriptor> columns = new LinkedHashMap<>();
        Map<String, Integer> slots = new LinkedHashMap<>();
        for (int c = 0; c < conjuncts.size(); c++) {
            ListLayout layout = layouts.get(c);
            if (layout == null) {
                continue;
            }
            NestedPredicate predicate = conjuncts.get(c).predicate();
            ColumnDescriptor source = layout.structureSource();
            String structureKey = String.join(".", source.getPath());
            types.putIfAbsent(structureKey, null);
            columns.put(structureKey, source);
            slots.put(structureKey, layout.slotDefinition());
            for (int i = 0; i < layout.leaves().size(); i++) {
                ColumnDescriptor leaf = layout.leaves().get(i);
                if (leaf != null) {
                    String key = String.join(".", leaf.getPath());
                    types.put(key, predicate.inputs().get(i).dataType());
                    columns.put(key, leaf);
                    slots.put(key, layout.slotDefinition());
                }
            }
        }
        Map<String, LeafRead> reads = new LinkedHashMap<>();
        boolean[] survivors = new boolean[rows];
        Arrays.fill(survivors, true);
        List<boolean[]> columnValues = new ArrayList<>();
        try {
            for (Map.Entry<String, ColumnDescriptor> column : columns.entrySet()) {
                String key = column.getKey();
                ColumnDescriptor leaf = column.getValue();
                DataType leafType = types.get(key);
                reads.put(
                    key,
                    leafType != null && NestedLeafBulkReader.supports(leafType, leaf.getPrimitiveType().getPrimitiveTypeName())
                        ? readInBulk(rowGroup, leaf, slots.get(key), rows, leafType, key)
                        : read(store, leaf, slots.get(key), rows, leafType, key)
                );
            }
            for (int c = 0; c < conjuncts.size(); c++) {
                boolean[] matched = matched(rows, conjuncts.get(c).predicate(), layouts.get(c), evaluators.get(c), reads);
                boolean negated = conjuncts.get(c).negated();
                if (conjuncts.get(c).column() != null) {
                    boolean[] values = new boolean[rows];
                    for (int r = 0; r < rows; r++) {
                        values[r] = matched[r] != negated;
                    }
                    columnValues.add(values);
                    continue;
                }
                for (int r = 0; r < rows; r++) {
                    survivors[r] &= matched[r] != negated;
                }
            }
        } finally {
            for (LeafRead read : reads.values()) {
                Releasables.close(read.block());
            }
        }
        return new Masks(survivors, columnValues);
    }

    private boolean[] matched(
        int rows,
        NestedPredicate predicate,
        ListLayout layout,
        ExpressionEvaluator evaluator,
        Map<String, LeafRead> reads
    ) {
        boolean[] matched = new boolean[rows];
        if (layout == null) {
            return matched;
        }
        LeafRead structure = reads.get(String.join(".", layout.structureSource().getPath()));
        int elements = structure.first()[rows];
        if (elements == 0) {
            return matched;
        }
        List<Attribute> inputs = predicate.inputs();
        if (inputs.isEmpty()) {
            Block constant = evaluator.eval(new Page(1));
            try {
                boolean childMatched = Boolean.TRUE.equals(BlockUtils.toJavaObject(constant, 0));
                for (int r = 0; r < rows; r++) {
                    matched[r] = childMatched && structure.first()[r + 1] > structure.first()[r];
                }
            } finally {
                constant.close();
            }
            return matched;
        }
        Block[] blocks = new Block[inputs.size()];
        Page page = null;
        Block result = null;
        try {
            for (int i = 0; i < blocks.length; i++) {
                ColumnDescriptor leaf = layout.leaves().get(i);
                if (leaf == null) {
                    blocks[i] = blockFactory.newConstantNullBlock(elements);
                } else {
                    blocks[i] = reads.get(String.join(".", leaf.getPath())).block();
                    blocks[i].incRef();
                }
            }
            page = new Page(elements, blocks);
            result = evaluator.eval(page);
            int[] first = structure.first();
            BooleanBlock booleans = result instanceof BooleanBlock b ? b : null;
            for (int r = 0; r < rows; r++) {
                for (int e = first[r]; e < first[r + 1]; e++) {
                    boolean satisfied = booleans != null
                        ? booleans.getValueCount(e) == 1 && booleans.getBoolean(booleans.getFirstValueIndex(e))
                        : result.getValueCount(e) == 1 && Boolean.TRUE.equals(BlockUtils.toJavaObject(result, e));
                    if (satisfied) {
                        matched[r] = true;
                        break;
                    }
                }
            }
            return matched;
        } finally {
            Releasables.close(result);
            if (page != null) {
                page.releaseBlocks();
            } else {
                for (Block block : blocks) {
                    Releasables.close(block);
                }
            }
        }
    }

    record LeafRead(int[] first, Block block) {}

    private LeafRead readInBulk(PageReadStore rowGroup, ColumnDescriptor leaf, int slotDefinition, int rows, DataType type, String path) {
        try {
            return NestedLeafBulkReader.read(rowGroup.getPageReader(leaf), leaf, slotDefinition, rows, type, path, blockFactory);
        } catch (IOException e) {
            throw new IllegalStateException("failed to read the nested columns", e);
        }
    }

    private LeafRead read(ColumnReadStoreImpl store, ColumnDescriptor leaf, int slotDefinition, int rows, DataType type, String path) {
        PrimitiveTypeName physical = leaf.getPrimitiveType().getPrimitiveTypeName();
        ColumnReader reader = store.getColumnReader(leaf);
        long total = reader.getTotalValueCount();
        Block.Builder builder = type == null ? null : builder(type, physical, leaf, path, (int) Math.min(total, Integer.MAX_VALUE));
        int[] first = new int[rows + 1];
        BytesRef scratch = new BytesRef();
        boolean done = false;
        try {
            int row = -1;
            int elements = 0;
            for (long i = 0; i < total; i++) {
                int repetition = reader.getCurrentRepetitionLevel();
                int definition = reader.getCurrentDefinitionLevel();
                if (repetition == 0) {
                    row++;
                    first[row] = elements;
                }
                if (definition >= slotDefinition) {
                    elements++;
                    if (builder != null) {
                        if (definition == leaf.getMaxDefinitionLevel()) {
                            append(builder, reader, physical, type, scratch);
                        } else {
                            builder.appendNull();
                        }
                    }
                } else if (definition == leaf.getMaxDefinitionLevel()) {
                    throw new IllegalStateException("definition level of a value is below its list element");
                }
                if (definition == leaf.getMaxDefinitionLevel() && builder == null) {
                    discard(reader, physical);
                }
                reader.consume();
            }
            if (row + 1 != rows) {
                throw new IllegalStateException("NESTED_ANY over [" + path + "] read [" + (row + 1) + "] rows, expected [" + rows + "]");
            }
            first[rows] = elements;
            Block block = builder == null ? null : builder.build();
            done = true;
            return new LeafRead(first, block);
        } finally {
            if (done == false && builder != null) {
                builder.close();
            }
        }
    }

    private Block.Builder builder(DataType type, PrimitiveTypeName physical, ColumnDescriptor leaf, String path, int expected) {
        boolean fits = switch (type) {
            case KEYWORD -> physical == PrimitiveTypeName.BINARY;
            case LONG -> physical == PrimitiveTypeName.INT32 || physical == PrimitiveTypeName.INT64;
            case INTEGER -> physical == PrimitiveTypeName.INT32;
            case DOUBLE -> physical == PrimitiveTypeName.DOUBLE || physical == PrimitiveTypeName.FLOAT;
            case BOOLEAN -> physical == PrimitiveTypeName.BOOLEAN;
            default -> false;
        };
        if (fits == false) {
            throw new IllegalArgumentException(
                "NESTED_ANY over ["
                    + path
                    + "] cannot read Parquet leaf ["
                    + String.join(".", leaf.getPath())
                    + "] of type ["
                    + physical
                    + "] as ["
                    + type
                    + "]"
            );
        }
        return switch (type) {
            case KEYWORD -> blockFactory.newBytesRefBlockBuilder(expected);
            case LONG -> blockFactory.newLongBlockBuilder(expected);
            case INTEGER -> blockFactory.newIntBlockBuilder(expected);
            case DOUBLE -> blockFactory.newDoubleBlockBuilder(expected);
            case BOOLEAN -> blockFactory.newBooleanBlockBuilder(expected);
            default -> throw new IllegalArgumentException("unsupported nested leaf type [" + type + "]");
        };
    }

    private static void append(Block.Builder builder, ColumnReader reader, PrimitiveTypeName physical, DataType type, BytesRef scratch) {
        switch (type) {
            case KEYWORD -> appendKeyword((BytesRefBlock.Builder) builder, reader.getBinary(), scratch);
            case LONG -> ((LongBlock.Builder) builder).appendLong(
                physical == PrimitiveTypeName.INT32 ? reader.getInteger() : reader.getLong()
            );
            case INTEGER -> ((IntBlock.Builder) builder).appendInt(reader.getInteger());
            case DOUBLE -> ((DoubleBlock.Builder) builder).appendDouble(
                physical == PrimitiveTypeName.FLOAT ? reader.getFloat() : reader.getDouble()
            );
            case BOOLEAN -> ((BooleanBlock.Builder) builder).appendBoolean(reader.getBoolean());
            default -> throw new IllegalArgumentException("unsupported nested leaf type [" + type + "]");
        }
    }

    /** The builder copies the bytes, so {@code scratch} can point at the value's own array and be reused for the next one. */
    private static void appendKeyword(BytesRefBlock.Builder builder, Binary value, BytesRef scratch) {
        ByteBuffer buffer = value.toByteBuffer();
        if (buffer.hasArray()) {
            scratch.bytes = buffer.array();
            scratch.offset = buffer.arrayOffset() + buffer.position();
            scratch.length = buffer.remaining();
        } else {
            byte[] copy = value.getBytes();
            scratch.bytes = copy;
            scratch.offset = 0;
            scratch.length = copy.length;
        }
        builder.appendBytesRef(scratch);
    }

    private static void discard(ColumnReader reader, PrimitiveTypeName physical) {
        switch (physical) {
            case BINARY, FIXED_LEN_BYTE_ARRAY, INT96 -> reader.getBinary();
            case INT32 -> reader.getInteger();
            case INT64 -> reader.getLong();
            case FLOAT -> reader.getFloat();
            case DOUBLE -> reader.getDouble();
            case BOOLEAN -> reader.getBoolean();
        }
    }

    private static ListLayout resolve(MessageType schema, NestedPredicate predicate) {
        String[] parts = predicate.path().split("\\.");
        GroupType current = schema;
        int level = 0;
        for (String part : parts) {
            if (current.containsField(part) == false) {
                return null;
            }
            Type type = current.getType(part);
            if (type.isPrimitive()) {
                throw unsupported(predicate, "[" + part + "] is not a list");
            }
            if (type.isRepetition(Type.Repetition.REQUIRED) == false) {
                level++;
            }
            current = type.asGroupType();
        }
        if ((current.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation) == false
            || current.getFieldCount() != 1
            || current.getType(0).isRepetition(Type.Repetition.REPEATED) == false) {
            throw unsupported(predicate, "it is not a Parquet list");
        }
        Type repeated = current.getType(0);
        level++;
        int slotDefinition = level;
        boolean separateElement = ParquetFormatReader.isListElementType(repeated, current.getName()) == false;
        Type element = separateElement ? repeated.asGroupType().getType(0) : repeated;
        if (element.isPrimitive()) {
            throw unsupported(predicate, "its elements are not structures");
        }
        List<String> elementPath = new ArrayList<>(Arrays.asList(parts));
        elementPath.add(repeated.getName());
        if (separateElement) {
            elementPath.add(element.getName());
        }
        ColumnDescriptor structure = null;
        for (ColumnDescriptor column : schema.getColumns()) {
            if (startsWith(column.getPath(), elementPath) && column.getMaxRepetitionLevel() == 1) {
                structure = column;
                break;
            }
        }
        if (structure == null) {
            throw unsupported(predicate, "its elements have no leaf that repeats only with the list");
        }
        List<ColumnDescriptor> leaves = new ArrayList<>();
        for (String relative : predicate.relativePaths()) {
            List<String> full = new ArrayList<>(elementPath);
            full.addAll(Arrays.asList(relative.split("\\.")));
            String[] fullPath = full.toArray(String[]::new);
            if (schema.containsPath(fullPath) == false) {
                leaves.add(null);
                continue;
            }
            if (schema.getType(fullPath).isPrimitive() == false) {
                throw unsupported(predicate, "[" + relative + "] is not a leaf");
            }
            ColumnDescriptor leaf = schema.getColumnDescription(fullPath);
            if (leaf.getMaxRepetitionLevel() != 1) {
                throw unsupported(predicate, "[" + relative + "] repeats inside the element");
            }
            leaves.add(leaf);
        }
        return new ListLayout(slotDefinition, structure, leaves);
    }

    private static boolean startsWith(String[] path, List<String> prefix) {
        if (path.length <= prefix.size()) {
            return false;
        }
        for (int i = 0; i < prefix.size(); i++) {
            if (path[i].equals(prefix.get(i)) == false) {
                return false;
            }
        }
        return true;
    }

    private static IllegalArgumentException unsupported(NestedPredicate predicate, String reason) {
        return new IllegalArgumentException("NESTED_ANY cannot read [" + predicate.path() + "] from this Parquet file: " + reason);
    }

    private static List<Type> prune(GroupType group, List<String[]> needed, int depth) {
        Map<String, Type> kept = new LinkedHashMap<>();
        for (Type child : group.getFields()) {
            List<String[]> below = new ArrayList<>();
            for (String[] path : needed) {
                if (path.length > depth && path[depth].equals(child.getName())) {
                    below.add(path);
                }
            }
            if (below.isEmpty()) {
                continue;
            }
            if (child.isPrimitive()) {
                kept.put(child.getName(), child);
            } else {
                GroupType childGroup = child.asGroupType();
                Types.GroupBuilder<GroupType> rebuilt = Types.buildGroup(childGroup.getRepetition());
                if (childGroup.getLogicalTypeAnnotation() != null) {
                    rebuilt.as(childGroup.getLogicalTypeAnnotation());
                }
                kept.put(
                    child.getName(),
                    rebuilt.addFields(prune(childGroup, below, depth + 1).toArray(Type[]::new)).named(childGroup.getName())
                );
            }
        }
        return new ArrayList<>(kept.values());
    }

    @Override
    public void close() {
        Releasables.close(evaluators);
    }
}
