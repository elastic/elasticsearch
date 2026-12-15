/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.CompositeBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.Set;

/**
 * What a reader puts in a column's channel when it is asked to read the column's elements
 * ({@link FormatReader#withElementReads}). Child {@code i} is the {@code i}th of the requested column's
 * {@link DatasetField#leaves()}. One position per parent row, packed as a {@link CompositeBlock}:
 * <ul>
 * <li>sub-block {@code 0}: an {@link IntBlock} with no nulls, the row's element count; {@code 0} for a null or empty list;</li>
 * <li>sub-block {@code 1 + 2i}: the row's non-null values of child {@code i} in element order, null when there are none;</li>
 * <li>sub-block {@code 2 + 2i}: an ascending {@link IntBlock} of the ordinals of the row's elements whose child {@code i}
 *     is null, null when there are none.</li>
 * </ul>
 * A row with elements but neither values nor null ordinals for a child reads that child as null in every element: that is
 * how a child the file does not have is packed. A plain all-null block in place of the composite means no row has elements.
 * <p>
 * Because every sub-block is positioned by parent row, filtering and slicing the page keep each row with its elements. The
 * block is built and consumed on the same node and must not be sent to another.
 */
public final class NestedElements {
    /** The element types {@link #unpack} copies: one value per position, copyable by {@link Block.Builder#copyFrom}. */
    public static final Set<ElementType> SUPPORTED_TYPES = Set.of(
        ElementType.BOOLEAN,
        ElementType.INT,
        ElementType.LONG,
        ElementType.FLOAT,
        ElementType.DOUBLE,
        ElementType.BYTES_REF
    );

    private NestedElements() {}

    /**
     * Packs the element block. Takes ownership of every argument, and releases them all if packing fails. Because each
     * block is owned by its slot, the same block instance must not be passed in two slots.
     *
     * @param counts       the element count of each row, never null
     * @param values       per child, the values block
     * @param nullOrdinals per child, the null-ordinals block
     */
    public static Block pack(IntBlock counts, Block[] values, Block[] nullOrdinals) {
        boolean success = false;
        try {
            if (values.length != nullOrdinals.length) {
                throw new IllegalArgumentException(
                    "expected one null-ordinals block per values block, got [" + nullOrdinals.length + "] for [" + values.length + "]"
                );
            }
            if (counts.nullValuesCount() > 0) {
                throw new IllegalArgumentException("element counts must not be null");
            }
            for (int p = 0; p < counts.getPositionCount(); p++) {
                int count = counts.getInt(counts.getFirstValueIndex(p));
                if (count < 0) {
                    throw new IllegalArgumentException("element count of row [" + p + "] must not be negative, got [" + count + "]");
                }
            }
            Block[] blocks = new Block[1 + 2 * values.length];
            blocks[0] = counts;
            for (int i = 0; i < values.length; i++) {
                ElementType type = nullOrdinals[i].elementType();
                if (type != ElementType.INT && type != ElementType.NULL) {
                    throw new IllegalArgumentException("null ordinals of child [" + i + "] must be [INT], got [" + type + "]");
                }
                blocks[1 + 2 * i] = values[i];
                blocks[2 + 2 * i] = nullOrdinals[i];
            }
            Block packed = new CompositeBlock(blocks);
            success = true;
            return packed;
        } finally {
            if (success == false) {
                Releasables.close(counts);
                Releasables.close(values);
                Releasables.close(nullOrdinals);
            }
        }
    }

    /**
     * Whether {@code block}, read from {@code column}, carries elements. False for an all-null block, which is how a file
     * without the column, or with a null-filled one, arrives.
     *
     * @throws IllegalArgumentException when the file holds the column in another shape, such as a list of scalars
     */
    public static boolean hasElements(String column, Block block) {
        if (block instanceof CompositeBlock) {
            return true;
        }
        if (block.areAllValuesNull()) {
            return false;
        }
        throw new IllegalArgumentException(
            "NESTED_EXPAND cannot expand [" + column + "]: a file holds it as [" + block.elementType() + "] values, not structs"
        );
    }

    /** The number of children packed in {@code block}; {@code 0} for an all-null block. */
    public static int fieldCount(Block block) {
        CompositeBlock composite = composite(block);
        return composite == null ? 0 : (composite.getBlockCount() - 1) / 2;
    }

    /** The number of elements of {@code row}; {@code 0} for an all-null block. */
    public static int count(Block block, int row) {
        CompositeBlock composite = composite(block);
        if (composite == null) {
            return 0;
        }
        IntBlock counts = composite.getBlock(0);
        return counts.getInt(counts.getFirstValueIndex(row));
    }

    /**
     * Builds one block per requested child with one position per element, null where the element's child is null; a child
     * that is null in every element may come back as a constant null block whatever its type. The
     * elements of row {@code r} are positions {@code firstElement[r]} to {@code firstElement[r + 1]} of each.
     *
     * @param types      per requested child, the element type of its values
     * @param fieldSlots per requested child, its index {@code i} among the packed children
     */
    public static Elements unpack(Block block, ElementType[] types, int[] fieldSlots, BlockFactory factory) {
        if (types.length != fieldSlots.length) {
            throw new IllegalArgumentException("expected one type per child, got [" + types.length + "] for [" + fieldSlots.length + "]");
        }
        CompositeBlock composite = composite(block);
        int rows = block.getPositionCount();
        int[] firstElement = new int[rows + 1];
        if (composite != null) {
            IntBlock counts = composite.getBlock(0);
            for (int r = 0; r < rows; r++) {
                firstElement[r + 1] = Math.addExact(firstElement[r], counts.getInt(counts.getFirstValueIndex(r)));
            }
        }
        Block[] fields = new Block[fieldSlots.length];
        boolean success = false;
        try {
            for (int f = 0; f < fieldSlots.length; f++) {
                if (SUPPORTED_TYPES.contains(types[f]) == false) {
                    throw new IllegalArgumentException("cannot unpack children of type [" + types[f] + "]");
                }
                int slot = fieldSlots[f];
                if (slot < 0 || (composite != null && slot >= fieldCount(block))) {
                    throw new IllegalArgumentException("no child [" + slot + "] among [" + fieldCount(block) + "]");
                }
                fields[f] = composite == null
                    ? emptyField(types[f], factory)
                    : unpackField(composite, slot, types[f], firstElement, factory);
            }
            success = true;
            return new Elements(firstElement, fields);
        } finally {
            if (success == false) {
                Releasables.close(fields);
            }
        }
    }

    private static Block emptyField(ElementType type, BlockFactory factory) {
        try (Block.Builder builder = type.newBlockBuilder(0, factory)) {
            return builder.build();
        }
    }

    private static Block unpackField(CompositeBlock composite, int slot, ElementType type, int[] firstElement, BlockFactory factory) {
        Block values = composite.getBlock(1 + 2 * slot);
        IntBlock nullOrdinals = composite.getBlock(2 + 2 * slot);
        if (values.areAllValuesNull() == false && values.elementType() != type) {
            throw new IllegalArgumentException("child [" + slot + "] holds [" + values.elementType() + "], not [" + type + "]");
        }
        if (values.areAllValuesNull() && nullOrdinals.areAllValuesNull()) {
            return factory.newConstantNullBlock(firstElement[composite.getPositionCount()]);
        }
        int rows = composite.getPositionCount();
        try (Block expanded = values.expand(); Block.Builder builder = type.newBlockBuilder(firstElement[rows], factory)) {
            // A row occupies max(1, valueCount) positions of the expanded block: a null row keeps one null position.
            int rowStart = 0;
            for (int r = 0; r < rows; r++) {
                int elements = firstElement[r + 1] - firstElement[r];
                int valueCount = values.getValueCount(r);
                int nullCount = nullOrdinals.getValueCount(r);
                if (valueCount == 0 && nullCount == 0) {
                    for (int e = 0; e < elements; e++) {
                        builder.appendNull();
                    }
                } else {
                    if (valueCount + nullCount != elements) {
                        throw new IllegalStateException(
                            "row ["
                                + r
                                + "] has ["
                                + elements
                                + "] elements but ["
                                + valueCount
                                + "] values and ["
                                + nullCount
                                + "] nulls for child ["
                                + slot
                                + "]"
                        );
                    }
                    int firstNull = nullOrdinals.getFirstValueIndex(r);
                    // Checked before copying: strictly ascending ordinals below the count consume exactly the row's values.
                    int previous = -1;
                    for (int n = 0; n < nullCount; n++) {
                        int nullOrdinal = nullOrdinals.getInt(firstNull + n);
                        if (nullOrdinal <= previous || nullOrdinal >= elements) {
                            throw new IllegalStateException("row [" + r + "] has null ordinal [" + nullOrdinal + "] out of order");
                        }
                        previous = nullOrdinal;
                    }
                    int next = rowStart;
                    int element = 0;
                    for (int n = 0; n < nullCount; n++) {
                        int nullOrdinal = nullOrdinals.getInt(firstNull + n);
                        int run = nullOrdinal - element;
                        if (run > 0) {
                            copyRun(builder, expanded, next, next + run);
                            next += run;
                        }
                        builder.appendNull();
                        element = nullOrdinal + 1;
                    }
                    if (elements > element) {
                        copyRun(builder, expanded, next, next + elements - element);
                    }
                }
                rowStart += Math.max(1, valueCount);
            }
            return builder.build();
        }
    }

    /** {@link Block.Builder#copyFrom} checks the whole source for nulls on every call, so a run is copied by its type. */
    private static void copyRun(Block.Builder builder, Block from, int begin, int end) {
        switch (from.elementType()) {
            case BOOLEAN -> ((BooleanBlock.Builder) builder).copyFrom((BooleanBlock) from, begin, end);
            case INT -> ((IntBlock.Builder) builder).copyFrom((IntBlock) from, begin, end);
            case LONG -> ((LongBlock.Builder) builder).copyFrom((LongBlock) from, begin, end);
            case FLOAT -> ((FloatBlock.Builder) builder).copyFrom((FloatBlock) from, begin, end);
            case DOUBLE -> ((DoubleBlock.Builder) builder).copyFrom((DoubleBlock) from, begin, end);
            case BYTES_REF -> ((BytesRefBlock.Builder) builder).copyFrom((BytesRefBlock) from, begin, end);
            default -> throw new IllegalStateException("cannot copy values of type [" + from.elementType() + "]");
        }
    }

    private static CompositeBlock composite(Block block) {
        if (block instanceof CompositeBlock composite) {
            return composite;
        }
        if (block.areAllValuesNull()) {
            return null;
        }
        throw new IllegalStateException("expected an element block, got [" + block.elementType() + "]");
    }

    /**
     * Element-positioned children of a page of parent rows.
     *
     * @param firstElement {@code rows + 1} offsets: the elements of row {@code r} are {@code firstElement[r]} up to
     *                     {@code firstElement[r + 1]}
     * @param fields       per requested child, one position per element
     */
    public record Elements(int[] firstElement, Block[] fields) implements Releasable {
        @Override
        public void close() {
            Releasables.close(fields);
        }
    }
}
