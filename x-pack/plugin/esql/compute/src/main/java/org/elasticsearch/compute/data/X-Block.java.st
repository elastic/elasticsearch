/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

// begin generated imports
$if(BytesRef)$
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.PagedBytesCursor;
$endif$
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.index.mapper.BlockLoader;

import java.io.IOException;
// end generated imports

/**
 * Block that stores $type$ values.
 * This class is generated. Edit {@code X-Block.java.st} instead.
 */
$if(BytesRef)$
public sealed interface BytesRefBlock extends Block permits BytesRefArrayBlock, BytesRefVectorBlock, ConstantNullBlock,
    OrdinalBytesRefBlock, org.elasticsearch.compute.data.arrow.BytesRefArrowBufBlock$extraArrowBufBlockPermits$ {
$else$
public sealed interface $Type$Block extends Block permits $Type$ArrayBlock, $Type$VectorBlock, ConstantNullBlock, $Type$BigArrayBlock,
    org.elasticsearch.compute.data.arrow.$Type$ArrowBufBlock$extraArrowBufBlockPermits$ {
$endif$

$if(BytesRef)$
    BytesRef NULL_VALUE = new BytesRef();

    /**
     * Build a contiguous array of bytes for the value stored at the given
     * position. The underlying data is generally stored in pages that look
     * like {@code byte[][]} with some data spanning more than one of the
     * inner {@code byte[]} arrays. In that case, this builds a
     * {@code byte[]} in the {@link BytesRef}, copies the bytes, and returns
     * it. Otherwise, this returns a zero-copy snapshot of the
     * underlying data. Except arrow. Arrow always copies.
     * <p>
     *    If possible, use {@link #get} because it only needs to copy
     *    in the arrow implementation.
     * </p>
     * <p>
     *    There are {@link #getValueCount} values in each position. You can
     *    access them all with something like:
     * </p>
     * {@snippet lang="java":
     *    int start = getFirstValueIndex(position);
     *    int end = start + getValueCount(position);
     *    for (int i = start; i < end; i++) {
     *       BytesRef v = getBytesRef(i, scratch);
     *       // do stuff
     *    }
     * }
     * @param valueIndex the value index
     * @return the data value (as a BytesRef)
     */
    BytesRef getBytesRef(int valueIndex, BytesRef dest);

    /**
     * Retrieves the bytes value stored at the given value index using a
     * {@link PagedBytesCursor} for zero-copy access to the underlying paged
     * byte storage. Except arrow. Arrow always copies.
     * <p>
     *    There are {@link #getValueCount} values in each position. You can
     *    access them all with something like:
     * </p>
     * {@snippet lang="java":
     *    int start = getFirstValueIndex(position);
     *    int end = start + getValueCount(position);
     *    for (int i = start; i < end; i++) {
     *       PagedBytesCursor v = get(i, scratch);
     *       // do stuff
     *    }
     * }
     * @param valueIndex the value index
     * @param scratch the cursor to initialize and return
     * @return the initialized cursor pointing to the value's bytes
     */
    PagedBytesCursor get(int valueIndex, PagedBytesCursor scratch);

$else$
    /**
     * Retrieves the $type$ value stored at the given value index.
     * <p>
     *    The {@code valueIndex} for a position is between.
     * </p>
     * {@snippet :
     *    int start = getFirstValueIndex(position);  // @highlight
     *    int end = start + getValueCount(position);  // @highlight
     * }
     * @param valueIndex the value index
     * @return the data value (as a $type$)
     */
    $type$ get$Type$(int valueIndex);
$endif$

    /**
     * Checks if this block has the given value at position. If at this index we have a
     * multivalue, then it returns true if any values match.
     *
     * @param position the index at which we should check the value(s)
     * @param value the value to check against
$if(BytesRef)$
     * @param scratch the scratch BytesRef to use for this operation
$endif$
     */
    default boolean hasValue(int position, $type$ value$if(BytesRef)$, BytesRef scratch$endif$) {
        final var count = getValueCount(position);
        final var startIndex = getFirstValueIndex(position);
$if(BytesRef)$
$elseif(boolean)$
$else$
        final var BINARYSEARCH_THRESHOLD = 16;
        if (count > BINARYSEARCH_THRESHOLD && mvSortedAscending()) {
            return binarySearch(this, position, count, value) >= 0;
        }

$endif$
        final boolean nullElements = mayHaveNullElements();
        for (int index = startIndex; index < startIndex + count; index++) {
            if (nullElements && isNullElement(index)) {
                // a null element is not equal to any value
                continue;
            }
$if(BytesRef)$
            var ref = getBytesRef(index, scratch);
            if (value.equals(ref)) {
                return true;
            }
$else$
            if (value == get$Type$(index)) {
                return true;
            }
$endif$
        }
        return false;
    }

$if(BytesRef)$
$elseif(boolean)$
$else$
    /**
     * Perform a binary search on this block
     *
     * @param block to search in
     * @param startIndex
     * @param count number of positions to search beyond the startIndex
     * @param value to search for
     * @return position or negative number if not found
     */
    static int binarySearch($Type$Block block, int startIndex, int count, $type$ value) {
        int low = startIndex;
        int high = count - 1;

        while (low <= high) {
            int mid = (low + high) >>> 1;
            $type$ midVal = block.get$Type$(mid);

            if (midVal < value) low = mid + 1;
            else if (midVal > value) high = mid - 1;
            else return mid; // key found
        }
        return -(low + 1);  // key not found.
    }

$endif$
    @Override
    $Type$Vector asVector();

$if(BytesRef)$
    /**
     * Returns an ordinal bytesref block if this block is backed by a dictionary and ordinals; otherwise,
     * returns null. Callers must not release the returned block as no extra reference is retained by this method.
     */
    OrdinalBytesRefBlock asOrdinals();

    /**
     * An estimate of the bytes this block's values spell, as opposed to the memory it holds, taken without
     * reading the values one by one. Exact unless the values are read through a dictionary, where each one
     * counts as the dictionary's average term.
     */
    long estimateTotalValueBytes();

$elseif(boolean)$
    /**
     * Convert this to a {@link BooleanVector "mask"} that's appropriate for
     * passing to {@link #keepMask}. Null and multivalued positions will be
     * converted to {@code false}.
     */
    ToMask toMask();

$endif$
    @Override
    default $Type$Block slice(int beginInclusive, int endExclusive) {
        if (beginInclusive == 0 && endExclusive == getPositionCount()) {
            incRef();
            return this;
        }
        try ($Type$Block.Builder builder = blockFactory().new$Type$BlockBuilder(endExclusive - beginInclusive)) {
            builder.copyFrom(this, beginInclusive, endExclusive);
            return builder.build();
        }
    }

    @Override
    $Type$Block filter(boolean mayContainDuplicates, int[] positions, int offset, int length);

    @Override
    default $Type$Block filter(boolean mayContainDuplicates, int... positions) {
        return filter(mayContainDuplicates, positions, 0, positions.length);
    }

    /**
     * Make a deep copy of this {@link Block} using the provided {@link BlockFactory},
     * likely copying all data.
     */
    @Override
    default $Type$Block deepCopy(BlockFactory blockFactory) {
        try ($Type$Block.Builder builder = blockFactory.new$Type$BlockBuilder(getPositionCount())) {
            builder.copyFrom(this, 0, getPositionCount());
            builder.mvOrdering(mvOrdering());
            return builder.build();
        }
    }

    @Override
    $Type$Block keepMask(BooleanVector mask);

    @Override
    ReleasableIterator<? extends $Type$Block> lookup(IntBlock positions, ByteSizeValue targetBlockSize);

    @Override
    $Type$Block expand();

    /**
     * {@code block} rebuilt without its {@code null} elements: a position left with no values becomes {@code null}, one
     * left with a single value becomes single valued. Shared by the blocks that can hold {@code null} elements, as their
     * {@link #withoutNullElements()}.
     */
    static $Type$Block withoutNullElements($Type$Block block) {
$if(BytesRef)$
        BytesRef scratch = new BytesRef();
$endif$
        try (Builder builder = block.blockFactory().new$Type$BlockBuilder(block.getPositionCount())) {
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
                        builder.append$Type$(block.get$Type$(i$if(BytesRef)$, scratch$endif$));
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
$if(BytesRef)$
     * Scans all value indices to find the maximum.
$else$
     * Always {@code $BYTES$} since all $type$ values encode to the same number of bytes.
$endif$
     */
    int valueMaxByteSize();

    static $Type$Block readFrom(BlockStreamInput in) throws IOException {
        final byte serializationType = in.readByte();
        return switch (serializationType) {
            case SERIALIZE_BLOCK_VALUES -> $Type$Block.readValues(in);
            case SERIALIZE_BLOCK_VALUES_WITH_NULL_ELEMENTS -> $Type$Block.readValuesWithNullElements(in);
            case SERIALIZE_BLOCK_VECTOR -> $Type$Vector.readFrom(in.blockFactory(), in).asBlock();
            case SERIALIZE_BLOCK_ARRAY -> $Type$ArrayBlock.readArrayBlock(in.blockFactory(), in);
$if(BytesRef)$
            case SERIALIZE_BLOCK_ORDINAL -> OrdinalBytesRefBlock.readOrdinalBlock(in.blockFactory(), in);
$else$
            case SERIALIZE_BLOCK_BIG_ARRAY -> $Type$BigArrayBlock.readArrayBlock(in.blockFactory(), in);
$endif$
            default -> {
                assert false : "invalid block serialization type " + serializationType;
                throw new IllegalStateException("invalid serialization type " + serializationType);
            }
        };
    }

    private static $Type$Block readValues(BlockStreamInput in) throws IOException {
        final int positions = in.readVInt();
        try ($Type$Block.Builder builder = in.blockFactory().new$Type$BlockBuilder(positions)) {
            for (int i = 0; i < positions; i++) {
                if (in.readBoolean()) {
                    builder.appendNull();
                } else {
                    final int valueCount = in.readVInt();
                    builder.beginPositionEntry();
                    for (int valueIndex = 0; valueIndex < valueCount; valueIndex++) {
                        builder.append$Type$(in.read$Type$());
                    }
                    builder.endPositionEntry();
                }
            }
            return builder.build();
        }
    }

    private static $Type$Block readValuesWithNullElements(BlockStreamInput in) throws IOException {
        final int positions = in.readVInt();
        try ($Type$Block.Builder builder = in.blockFactory().new$Type$BlockBuilder(positions)) {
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
                        builder.append$Type$(in.read$Type$());
                    }
                }
                builder.endPositionEntry();
            }
            return builder.build();
        }
    }

    private static void writeValuesWithNullElements($Type$Block block, StreamOutput out) throws IOException {
$if(BytesRef)$
        BytesRef scratch = new BytesRef();
$endif$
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
$if(BytesRef)$
                    out.write$Type$(block.get$Type$(i, scratch));
$else$
                    out.write$Type$(block.get$Type$(i));
$endif$
                }
            }
        }
    }

    @Override
    default void writeTo(StreamOutput out) throws IOException {
        if (mayHaveNullElements()) {
            Block.ensureNullElementsSupported(out.getTransportVersion());
            out.writeByte(SERIALIZE_BLOCK_VALUES_WITH_NULL_ELEMENTS);
            $Type$Block.writeValuesWithNullElements(this, out);
            return;
        }
        $Type$Vector vector = asVector();
        final var version = out.getTransportVersion();
        if (vector != null) {
            out.writeByte(SERIALIZE_BLOCK_VECTOR);
            vector.writeTo(out);
        } else if (this instanceof $Type$ArrayBlock b) {
            out.writeByte(SERIALIZE_BLOCK_ARRAY);
            b.writeArrayBlock(out);
$if(BytesRef)$
        } else if (this instanceof OrdinalBytesRefBlock b && b.isDense()) {
            out.writeByte(SERIALIZE_BLOCK_ORDINAL);
            b.writeOrdinalBlock(out);
$else$
        } else if (this instanceof $Type$BigArrayBlock b) {
            out.writeByte(SERIALIZE_BLOCK_BIG_ARRAY);
            b.writeArrayBlock(out);
$endif$
        } else {
            out.writeByte(SERIALIZE_BLOCK_VALUES);
            $Type$Block.writeValues(this, out);
        }
    }

    private static void writeValues($Type$Block block, StreamOutput out) throws IOException {
        final int positions = block.getPositionCount();
        out.writeVInt(positions);
        for (int pos = 0; pos < positions; pos++) {
            if (block.isNull(pos)) {
                out.writeBoolean(true);
            } else {
                out.writeBoolean(false);
                final int valueCount = block.getValueCount(pos);
                out.writeVInt(valueCount);
$if(BytesRef)$
                var scratch = new BytesRef();
$endif$
                for (int valueIndex = 0; valueIndex < valueCount; valueIndex++) {
$if(BytesRef)$
                    out.write$Type$(block.get$Type$(block.getFirstValueIndex(pos) + valueIndex, scratch));
$else$
                    out.write$Type$(block.get$Type$(block.getFirstValueIndex(pos) + valueIndex));
$endif$
                }
            }
        }
    }

    /**
     * Compares the given object with this block for equality. Returns {@code true} if and only if the
     * given object is a $Type$Block, and both blocks are {@link #equals($Type$Block, $Type$Block) equal}.
     */
    @Override
    boolean equals(Object obj);

    /** Returns the hash code of this block, as defined by {@link #hash($Type$Block)}. */
    @Override
    int hashCode();

    /**
     * Returns {@code true} if the given blocks are equal to each other, otherwise {@code false}.
     * Two blocks are considered equal if they have the same position count, and contain the same
     * values (including absent null values) in the same order. This definition ensures that the
     * equals method works properly across different implementations of the $Type$Block interface.
     */
    static boolean equals($Type$Block block1, $Type$Block block2) {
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
$if(BytesRef)$
                    if (block1.getBytesRef(b1ValueIdx + valueIndex, new BytesRef())
                        .equals(block2.getBytesRef(b2ValueIdx + valueIndex, new BytesRef())) == false) {
$else$
                    if (block1.get$Type$(b1ValueIdx + valueIndex) != block2.get$Type$(b2ValueIdx + valueIndex)) {
$endif$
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
    static int hash($Type$Block block) {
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
$if(BytesRef)$
                    result = 31 * result + block.getBytesRef(firstValueIdx + valueIndex, new BytesRef()).hashCode();
$elseif(boolean)$
                    result = 31 * result + Boolean.hashCode(block.getBoolean(firstValueIdx + valueIndex));
$elseif(int)$
                    result = 31 * result + block.getInt(firstValueIdx + valueIndex);
$elseif(float)$
                    result = 31 * result + Float.floatToIntBits(block.getFloat(firstValueIdx + valueIndex));
$elseif(long)$
                    long element = block.getLong(firstValueIdx + valueIndex);
                    result = 31 * result + (int) (element ^ (element >>> 32));
$elseif(double)$
                    long element = Double.doubleToLongBits(block.getDouble(firstValueIdx + valueIndex));
                    result = 31 * result + (int) (element ^ (element >>> 32));
$endif$
                }
            }
        }
        return result;
    }

    /**
     * Builder for {@link $Type$Block}
     */
    sealed interface Builder extends Block.Builder, BlockLoader.$Type$Builder permits $Type$BlockBuilder {
        /**
         * Appends a $type$ to the current entry.
         */
        @Override
        Builder append$Type$($type$ value);

$if(BytesRef)$
        @Override
        Builder appendBytesReference(BytesReference value);

        /**
         * Appends a BytesRef to the current entry using a {@link PagedBytesCursor}.
         */
        Builder append(PagedBytesCursor value);

$endif$
        /**
         * Copy the values in {@code block} from {@code beginInclusive} to
         * {@code endExclusive} into this builder.
         */
        Builder copyFrom($Type$Block block, int beginInclusive, int endExclusive);

        /**
         * Copy the values in {@code block} at {@code position}. If this position
         * has a single value, this'll copy a single value. If this positions has
         * many values, it'll copy all of them. If this is {@code null}, then it'll
         * copy the {@code null}.
$if(BytesRef)$
         * @param scratch Scratch string used to prevent allocation. Share this
                          between many calls to this function.
$endif$
         */
        Builder copyFrom($Type$Block block, int position$if(BytesRef)$, BytesRef scratch$endif$);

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
        Builder appendSlots($Type$Block block, int first, int count$if(BytesRef)$, BytesRef scratch$endif$);

        @Override
        Builder beginPositionEntry();

        @Override
        Builder endPositionEntry();

        @Override
        Builder copyFrom(Block block, int beginInclusive, int endExclusive);

        @Override
        Builder mvOrdering(Block.MvOrdering mvOrdering);

        @Override
        $Type$Block build();
    }
}
