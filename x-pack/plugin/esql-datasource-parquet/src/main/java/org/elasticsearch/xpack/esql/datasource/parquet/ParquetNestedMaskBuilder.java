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
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.Utf8Sanitizer;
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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Decides, for one row group, which rows hold a list element that satisfies each nested predicate. It reads
 * only the leaves the predicates name, takes the elements of each row from the repetition and definition levels, evaluates the
 * body over all elements of the row group in one page and ORs the answers per row with the three-valued logic of {@code NESTED_ANY}:
 * a null element of a list is not a child, and a row whose children give no {@code true} but a {@code null} is neither kept nor
 * dropped by a negation. One instance serves one file, so {@link #bind} is called once. The caller owns the {@link DriverContext}
 * and finishes it, so the warnings the predicates record are not lost.
 */
final class ParquetNestedMaskBuilder implements Releasable {
    private record ListLayout(int elementDefinition, ColumnDescriptor structure, List<ColumnDescriptor> leaves) {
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

    ParquetNestedMaskBuilder(ParquetNestedFilter filter, DriverContext driverContext) {
        this.conjuncts = filter.conjuncts();
        this.columns = filter.columns();
        this.blockFactory = driverContext.blockFactory();
        this.driverContext = driverContext;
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
        if (requestedSchema != null) {
            throw new IllegalStateException("a nested mask builder serves one file and is already bound");
        }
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

    record Column(boolean[] values, boolean[] nulls) {}

    record Masks(boolean[] survivors, List<Column> columns) {}

    Masks mask(PageReadStore rowGroup, String createdBy) {
        int rows = Math.toIntExact(rowGroup.getRowCount());
        ColumnReadStoreImpl store = new ColumnReadStoreImpl(
            rowGroup,
            new ParquetColumnDecoding.NoOpGroupConverter(requestedSchema),
            requestedSchema,
            createdBy != null ? createdBy : ""
        );
        Map<String, DataType> types = new LinkedHashMap<>();
        Map<String, ColumnDescriptor> descriptors = new LinkedHashMap<>();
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
            descriptors.put(structureKey, source);
            slots.put(structureKey, layout.elementDefinition());
            for (int i = 0; i < layout.leaves().size(); i++) {
                ColumnDescriptor leaf = layout.leaves().get(i);
                if (leaf != null) {
                    String key = String.join(".", leaf.getPath());
                    DataType type = predicate.inputs().get(i).dataType();
                    DataType previous = types.put(key, type);
                    if (previous != null && previous != type) {
                        throw new IllegalArgumentException(
                            "NESTED_ANY reads Parquet leaf [" + key + "] as both [" + previous + "] and [" + type + "]"
                        );
                    }
                    descriptors.put(key, leaf);
                    slots.put(key, layout.elementDefinition());
                }
            }
        }
        Map<String, LeafRead> reads = new LinkedHashMap<>();
        boolean[] survivors = new boolean[rows];
        Arrays.fill(survivors, true);
        List<Column> columnValues = new ArrayList<>();
        try {
            for (Map.Entry<String, ColumnDescriptor> column : descriptors.entrySet()) {
                String key = column.getKey();
                reads.put(key, read(store, column.getValue(), slots.get(key), rows, types.get(key), key));
            }
            for (int c = 0; c < conjuncts.size(); c++) {
                Answers answers = answers(rows, conjuncts.get(c).predicate(), layouts.get(c), evaluators.get(c), reads);
                boolean negated = conjuncts.get(c).negated();
                if (conjuncts.get(c).column() != null) {
                    boolean[] values = new boolean[rows];
                    boolean[] nulls = new boolean[rows];
                    for (int r = 0; r < rows; r++) {
                        nulls[r] = answers.isNull(r);
                        values[r] = negated ? answers.isFalse(r) : answers.isTrue(r);
                    }
                    columnValues.add(new Column(values, nulls));
                    continue;
                }
                for (int r = 0; r < rows; r++) {
                    survivors[r] &= negated ? answers.isFalse(r) : answers.isTrue(r);
                }
            }
        } finally {
            for (LeafRead read : reads.values()) {
                Releasables.close(read.block());
            }
        }
        return new Masks(survivors, columnValues);
    }

    private record Answers(boolean[] matched, boolean[] unknown) {
        boolean isTrue(int row) {
            return matched[row];
        }

        boolean isFalse(int row) {
            return matched[row] == false && unknown[row] == false;
        }

        boolean isNull(int row) {
            return matched[row] == false && unknown[row];
        }
    }

    private Answers answers(
        int rows,
        NestedPredicate predicate,
        ListLayout layout,
        ExpressionEvaluator evaluator,
        Map<String, LeafRead> reads
    ) {
        boolean[] matched = new boolean[rows];
        boolean[] unknown = new boolean[rows];
        Answers answers = new Answers(matched, unknown);
        if (layout == null) {
            return answers;
        }
        LeafRead structure = reads.get(String.join(".", layout.structureSource().getPath()));
        int elements = structure.first()[rows];
        if (elements == 0) {
            return answers;
        }
        List<Attribute> inputs = predicate.inputs();
        if (inputs.isEmpty()) {
            Block constant = evaluator.eval(new Page(1));
            try {
                boolean childUnknown = constant.getValueCount(0) != 1;
                boolean childMatched = childUnknown == false && Boolean.TRUE.equals(BlockUtils.toJavaObject(constant, 0));
                for (int r = 0; r < rows; r++) {
                    if (structure.first()[r + 1] > structure.first()[r]) {
                        matched[r] = childMatched;
                        unknown[r] = childUnknown;
                    }
                }
            } finally {
                constant.close();
            }
            return answers;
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
                    if (result.getValueCount(e) != 1) {
                        unknown[r] = true;
                        continue;
                    }
                    boolean satisfied = booleans != null
                        ? booleans.getBoolean(booleans.getFirstValueIndex(e))
                        : Boolean.TRUE.equals(BlockUtils.toJavaObject(result, e));
                    if (satisfied) {
                        matched[r] = true;
                        break;
                    }
                }
            }
            return answers;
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

    private record LeafRead(int[] first, Block block) {}

    private LeafRead read(ColumnReadStoreImpl store, ColumnDescriptor leaf, int elementDefinition, int rows, DataType type, String path) {
        PrimitiveTypeName physical = leaf.getPrimitiveType().getPrimitiveTypeName();
        ColumnReader reader = store.getColumnReader(leaf);
        long total = reader.getTotalValueCount();
        Block.Builder builder = type == null ? null : builder(type, physical, leaf, path, (int) Math.min(total, Integer.MAX_VALUE));
        int[] first = new int[rows + 1];
        BytesRef scratch = new BytesRef();
        boolean unsigned = ParquetColumnDecoding.isUnsignedInt32(leaf.getPrimitiveType());
        boolean done = false;
        try {
            int row = -1;
            int elements = 0;
            for (long i = 0; i < total; i++) {
                int repetition = reader.getCurrentRepetitionLevel();
                int definition = reader.getCurrentDefinitionLevel();
                if (repetition == 0) {
                    row++;
                    if (row >= rows) {
                        throw new IllegalStateException("NESTED_ANY over [" + path + "] read more than [" + rows + "] rows");
                    }
                    first[row] = elements;
                }
                if (definition >= elementDefinition) {
                    elements++;
                    if (builder != null) {
                        if (definition == leaf.getMaxDefinitionLevel()) {
                            append(builder, reader, physical, unsigned, type, scratch);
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
            default -> throw new IllegalArgumentException("unsupported nested leaf type [" + type + "]");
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

    private static void append(
        Block.Builder builder,
        ColumnReader reader,
        PrimitiveTypeName physical,
        boolean unsigned,
        DataType type,
        BytesRef scratch
    ) {
        switch (type) {
            case KEYWORD -> appendKeyword((BytesRefBlock.Builder) builder, reader.getBinary(), scratch);
            case LONG -> ((LongBlock.Builder) builder).appendLong(
                physical == PrimitiveTypeName.INT32
                    ? (unsigned ? Integer.toUnsignedLong(reader.getInteger()) : reader.getInteger())
                    : reader.getLong()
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
        builder.appendBytesRef(Utf8Sanitizer.sanitize(scratch));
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
        boolean separateElement = ParquetFormatReader.isListElementType(repeated, current.getName()) == false;
        Type element = separateElement ? repeated.asGroupType().getType(0) : repeated;
        if (element.isPrimitive()) {
            throw unsupported(predicate, "its elements are not structures");
        }
        int elementDefinition = level + (separateElement && element.isRepetition(Type.Repetition.OPTIONAL) ? 1 : 0);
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
        return new ListLayout(elementDefinition, structure, leaves);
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
