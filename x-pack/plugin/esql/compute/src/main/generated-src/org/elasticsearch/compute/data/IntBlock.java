/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

// begin generated imports
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.index.mapper.BlockLoader;

import java.io.IOException;
// end generated imports

/**
 * Block that stores int values.
 * This class is generated. Edit {@code X-Block.java.st} instead.
 */
public sealed interface IntBlock extends Block permits IntArrayBlock, IntVectorBlock, ConstantNullBlock, IntBigArrayBlock,
    org.elasticsearch.compute.data.arrow.IntArrowBufBlock, org.elasticsearch.compute.data.arrow.UInt8ArrowBufBlock,
    org.elasticsearch.compute.data.arrow.Int8ArrowBufBlock, org.elasticsearch.compute.data.arrow.UInt16ArrowBufBlock,
    org.elasticsearch.compute.data.arrow.Int16ArrowBufBlock {

    /**
     * Retrieves the int value stored at the given value index.
     * <p>
     *    The {@code valueIndex} for a position is between.
     * </p>
     * {@snippet :
     *    int start = getFirstValueIndex(position);  // @highlight
     *    int end = start + getValueCount(position);  // @highlight
     * }
     * @param valueIndex the value index
     * @return the data value (as a int)
     */
    int getInt(int valueIndex);

    /**
     * Checks if this block has the given value at position. If at this index we have a
     * multivalue, then it returns true if any values match.
     *
     * @param position the index at which we should check the value(s)
     * @param value the value to check against
     */
    default boolean hasValue(int position, int value) {
        final var count = getValueCount(position);
        final var startIndex = getFirstValueIndex(position);
        final var BINARYSEARCH_THRESHOLD = 16;
        if (count > BINARYSEARCH_THRESHOLD && mvSortedAscending()) {
            return binarySearch(this, position, count, value) >= 0;
        }

        final boolean nullElements = mayHaveNullElements();
        for (int index = startIndex; index < startIndex + count; index++) {
            if (nullElements && isNullElement(index)) {
                // a null element is not equal to any value
                continue;
            }
            if (value == getInt(index)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Perform a binary search on this block
     *
     * @param block to search in
     * @param startIndex
     * @param count number of positions to search beyond the startIndex
     * @param value to search for
     * @return position or negative number if not found
     */
    static int binarySearch(IntBlock block, int startIndex, int count, int value) {
        int low = startIndex;
        int high = count - 1;

        while (low <= high) {
            int mid = (low + high) >>> 1;
            int midVal = block.getInt(mid);

            if (midVal < value) low = mid + 1;
            else if (midVal > value) high = mid - 1;
            else return mid; // key found
        }
        return -(low + 1);  // key not found.
    }

    @Override
    IntVector asVector();

    @Override
    default IntBlock slice(int beginInclusive, int endExclusive) {
        if (beginInclusive == 0 && endExclusive == getPositionCount()) {
            incRef();
            return this;
        }
        try (IntBlock.Builder builder = blockFactory().newIntBlockBuilder(endExclusive - beginInclusive)) {
            builder.copyFrom(this, beginInclusive, endExclusive);
            return builder.build();
        }
    }

    @Override
    IntBlock filter(boolean mayContainDuplicates, int[] positions, int offset, int length);

    @Override
    default IntBlock filter(boolean mayContainDuplicates, int... positions) {
        return filter(mayContainDuplicates, positions, 0, positions.length);
    }

    /**
     * Make a deep copy of this {@link Block} using the provided {@link BlockFactory},
     * likely copying all data.
     */
    @Override
    default IntBlock deepCopy(BlockFactory blockFactory) {
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(getPositionCount())) {
            builder.copyFrom(this, 0, getPositionCount());
            builder.mvOrdering(mvOrdering());
            return builder.build();
        }
    }

    @Override
    IntBlock keepMask(BooleanVector mask);

    @Override
    ReleasableIterator<? extends IntBlock> lookup(IntBlock positions, ByteSizeValue targetBlockSize);

    @Override
    IntBlock expand();

    /**
     * {@code block} rebuilt without its {@code null} elements: a position left with no values becomes {@code null}, one
     * left with a single value becomes single valued. Shared by the blocks that can hold {@code null} elements, as their
     * {@link #withoutNullElements()}.
     */
    static IntBlock withoutNullElements(IntBlock block) {
        try (Builder builder = block.blockFactory().newIntBlockBuilder(block.getPositionCount())) {
            for (int p = 0; p < block.getPositionCount(); p++) {
                int first = block.getFirstValueIndex(p);
                int count = block.getValueCount(p);
                int values = count - block.nullElementCount(p);
                if (block.isNull(p) || values == 0) {
                    builder.appendNull();
                    continue;
                }
                if (values > 1) {
                    builder.beginPositionEntry();
                }
                for (int i = first; i < first + count; i++) {
                    if (block.isNullElement(i) == false) {
                        builder.appendInt(block.getInt(i));
                    }
                }
                if (values > 1) {
                    builder.endPositionEntry();
                }
            }
            return builder.build();
        }
    }

    /**
     * The maximum size in bytes of any single value stored in this block, or {@code 0} if there are no values.
     * Always {@code Integer.BYTES} since all int values encode to the same number of bytes.
     */
    int valueMaxByteSize();

    static IntBlock readFrom(BlockStreamInput in) throws IOException {
        final byte serializationType = in.readByte();
        return switch (serializationType) {
            case SERIALIZE_BLOCK_VALUES -> IntBlock.readValues(in);
            case SERIALIZE_BLOCK_VALUES_WITH_NULL_ELEMENTS -> IntBlock.readValuesWithNullElements(in);
            case SERIALIZE_BLOCK_VECTOR -> IntVector.readFrom(in.blockFactory(), in).asBlock();
            case SERIALIZE_BLOCK_ARRAY -> IntArrayBlock.readArrayBlock(in.blockFactory(), in);
            case SERIALIZE_BLOCK_BIG_ARRAY -> IntBigArrayBlock.readArrayBlock(in.blockFactory(), in);
            default -> {
                assert false : "invalid block serialization type " + serializationType;
                throw new IllegalStateException("invalid serialization type " + serializationType);
            }
        };
    }

    private static IntBlock readValues(BlockStreamInput in) throws IOException {
        final int positions = in.readVInt();
        try (IntBlock.Builder builder = in.blockFactory().newIntBlockBuilder(positions)) {
            for (int i = 0; i < positions; i++) {
                if (in.readBoolean()) {
                    builder.appendNull();
                } else {
                    final int valueCount = in.readVInt();
                    builder.beginPositionEntry();
                    for (int valueIndex = 0; valueIndex < valueCount; valueIndex++) {
                        builder.appendInt(in.readInt());
                    }
                    builder.endPositionEntry();
                }
            }
            return builder.build();
        }
    }

    private static IntBlock readValuesWithNullElements(BlockStreamInput in) throws IOException {
        final int positions = in.readVInt();
        try (IntBlock.Builder builder = in.blockFactory().newIntBlockBuilder(positions)) {
            for (int i = 0; i < positions; i++) {
                if (in.readBoolean()) {
                    builder.appendNull();
                    continue;
                }
                final int valueCount = in.readVInt();
                builder.beginPositionEntry();
                for (int valueIndex = 0; valueIndex < valueCount; valueIndex++) {
                    if (in.readBoolean()) {
                        builder.appendNullElement();
                    } else {
                        builder.appendInt(in.readInt());
                    }
                }
                builder.endPositionEntry();
            }
            return builder.build();
        }
    }

    private static void writeValuesWithNullElements(IntBlock block, StreamOutput out) throws IOException {
        final int positions = block.getPositionCount();
        out.writeVInt(positions);
        for (int pos = 0; pos < positions; pos++) {
            if (block.isNull(pos)) {
                out.writeBoolean(true);
                continue;
            }
            out.writeBoolean(false);
            final int valueCount = block.getValueCount(pos);
            final int first = block.getFirstValueIndex(pos);
            out.writeVInt(valueCount);
            for (int i = first; i < first + valueCount; i++) {
                boolean nullElement = block.isNullElement(i);
                out.writeBoolean(nullElement);
                if (nullElement == false) {
                    out.writeInt(block.getInt(i));
                }
            }
        }
    }

    @Override
    default void writeTo(StreamOutput out) throws IOException {
        if (mayHaveNullElements()) {
            Block.ensureNullElementsSupported(out.getTransportVersion());
            out.writeByte(SERIALIZE_BLOCK_VALUES_WITH_NULL_ELEMENTS);
            IntBlock.writeValuesWithNullElements(this, out);
            return;
        }
        IntVector vector = asVector();
        final var version = out.getTransportVersion();
        if (vector != null) {
            out.writeByte(SERIALIZE_BLOCK_VECTOR);
            vector.writeTo(out);
        } else if (this instanceof IntArrayBlock b) {
            out.writeByte(SERIALIZE_BLOCK_ARRAY);
            b.writeArrayBlock(out);
        } else if (this instanceof IntBigArrayBlock b) {
            out.writeByte(SERIALIZE_BLOCK_BIG_ARRAY);
            b.writeArrayBlock(out);
        } else {
            out.writeByte(SERIALIZE_BLOCK_VALUES);
            IntBlock.writeValues(this, out);
        }
    }

    private static void writeValues(IntBlock block, StreamOutput out) throws IOException {
        final int positions = block.getPositionCount();
        out.writeVInt(positions);
        for (int pos = 0; pos < positions; pos++) {
            if (block.isNull(pos)) {
                out.writeBoolean(true);
            } else {
                out.writeBoolean(false);
                final int valueCount = block.getValueCount(pos);
                out.writeVInt(valueCount);
                for (int valueIndex = 0; valueIndex < valueCount; valueIndex++) {
                    out.writeInt(block.getInt(block.getFirstValueIndex(pos) + valueIndex));
                }
            }
        }
    }

    /**
     * Compares the given object with this block for equality. Returns {@code true} if and only if the
     * given object is a IntBlock, and both blocks are {@link #equals(IntBlock, IntBlock) equal}.
     */
    @Override
    boolean equals(Object obj);

    /** Returns the hash code of this block, as defined by {@link #hash(IntBlock)}. */
    @Override
    int hashCode();

    /**
     * Returns {@code true} if the given blocks are equal to each other, otherwise {@code false}.
     * Two blocks are considered equal if they have the same position count, and contain the same
     * values (including absent null values) in the same order. This definition ensures that the
     * equals method works properly across different implementations of the IntBlock interface.
     */
    static boolean equals(IntBlock block1, IntBlock block2) {
        if (block1 == block2) {
            return true;
        }
        final int positions = block1.getPositionCount();
        if (positions != block2.getPositionCount()) {
            return false;
        }
        final boolean nullElements = block1.mayHaveNullElements() || block2.mayHaveNullElements();
        for (int pos = 0; pos < positions; pos++) {
            if (block1.isNull(pos) || block2.isNull(pos)) {
                if (block1.isNull(pos) != block2.isNull(pos)) {
                    return false;
                }
            } else {
                final int valueCount = block1.getValueCount(pos);
                if (valueCount != block2.getValueCount(pos)) {
                    return false;
                }
                final int b1ValueIdx = block1.getFirstValueIndex(pos);
                final int b2ValueIdx = block2.getFirstValueIndex(pos);
                for (int valueIndex = 0; valueIndex < valueCount; valueIndex++) {
                    boolean nullElement1 = nullElements && block1.isNullElement(b1ValueIdx + valueIndex);
                    if (nullElements && nullElement1 != block2.isNullElement(b2ValueIdx + valueIndex)) {
                        return false;
                    }
                    if (nullElement1) {
                        continue;
                    }
                    if (block1.getInt(b1ValueIdx + valueIndex) != block2.getInt(b2ValueIdx + valueIndex)) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    /**
     * Generates the hash code for the given block. The hash code is computed from the block's values.
     * This ensures that {@code block1.equals(block2)} implies that {@code block1.hashCode()==block2.hashCode()}
     * for any two blocks, {@code block1} and {@code block2}, as required by the general contract of
     * {@link Object#hashCode}.
     */
    static int hash(IntBlock block) {
        final int positions = block.getPositionCount();
        final boolean nullElements = block.mayHaveNullElements();
        int result = 1;
        for (int pos = 0; pos < positions; pos++) {
            if (block.isNull(pos)) {
                result = 31 * result - 1;
            } else {
                final int valueCount = block.getValueCount(pos);
                result = 31 * result + valueCount;
                final int firstValueIdx = block.getFirstValueIndex(pos);
                for (int valueIndex = 0; valueIndex < valueCount; valueIndex++) {
                    if (nullElements && block.isNullElement(firstValueIdx + valueIndex)) {
                        result = 31 * result - 2;
                        continue;
                    }
                    result = 31 * result + block.getInt(firstValueIdx + valueIndex);
                }
            }
        }
        return result;
    }

    /**
     * Builder for {@link IntBlock}
     */
    sealed interface Builder extends Block.Builder, BlockLoader.IntBuilder permits IntBlockBuilder {
        /**
         * Appends a int to the current entry.
         */
        @Override
        Builder appendInt(int value);

        /**
         * Copy the values in {@code block} from {@code beginInclusive} to
         * {@code endExclusive} into this builder.
         */
        Builder copyFrom(IntBlock block, int beginInclusive, int endExclusive);

        /**
         * Copy the values in {@code block} at {@code position}. If this position
         * has a single value, this'll copy a single value. If this positions has
         * many values, it'll copy all of them. If this is {@code null}, then it'll
         * copy the {@code null}.
         */
        Builder copyFrom(IntBlock block, int position);

        @Override
        Builder appendNull();

        @Override
        Builder appendNullElement();

        /**
         * Appends {@code count} consecutive value slots of {@code block}, from slot {@code first}, as one position,
         * {@code null} elements in place. One slot that is a value is appended as a single value; anything else is a
         * multivalued entry, so a single {@code null} element is {@code [null]}, not a {@code null} position.
         * {@code count} is at least one, and the slots belong to one position that is not {@code null}.
         */
        Builder appendSlots(IntBlock block, int first, int count);

        @Override
        Builder beginPositionEntry();

        @Override
        Builder endPositionEntry();

        @Override
        Builder copyFrom(Block block, int beginInclusive, int endExclusive);

        @Override
        Builder mvOrdering(Block.MvOrdering mvOrdering);

        @Override
        IntBlock build();
    }
}
