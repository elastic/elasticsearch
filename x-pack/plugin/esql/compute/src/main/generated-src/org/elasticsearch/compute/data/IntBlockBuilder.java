/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

// begin generated imports
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.IntArray;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;
// end generated imports

/**
 * Block build of IntBlocks.
 * This class is generated. Edit {@code X-BlockBuilder.java.st} instead.
 */
final class IntBlockBuilder extends AbstractBlockBuilder implements IntBlock.Builder {

    private int[] values;
    private final boolean enablePooling;
    private long extraPooledBytes;

    IntBlockBuilder(int estimatedSize, BlockFactory blockFactory, boolean enablePooling) {
        super(blockFactory);
        this.enablePooling = enablePooling;
        int initialSize = Math.max(estimatedSize, 2);
        if (enablePooling) {
            values = blockFactory.acquireInts(initialSize);
            estimatedBytes = LocalArrayPool.usedBytesForInts(values.length);
            extraPooledBytes = LocalArrayPool.usedBytesForInts(values.length - initialSize);
        } else {
            adjustBreaker(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) initialSize * elementSize());
            values = new int[initialSize];
        }
    }

    @Override
    public IntBlockBuilder appendInt(int value) {
        ensureCapacity();
        values[valueCount] = value;
        hasNonNullValue = true;
        valueCount++;
        updatePosition();
        return this;
    }

    @Override
    protected int elementSize() {
        return Integer.BYTES;
    }

    @Override
    protected int valuesLength() {
        return values.length;
    }

    @Override
    protected void growValuesArray(int newSize) {
        values = Arrays.copyOf(values, newSize);
        extraPooledBytes = 0;
    }

    @Override
    public IntBlockBuilder appendNull() {
        super.appendNull();
        return this;
    }

    @Override
    public IntBlockBuilder beginPositionEntry() {
        super.beginPositionEntry();
        return this;
    }

    @Override
    public IntBlockBuilder appendNullElement() {
        appendNullElementSlot();
        return this;
    }

    @Override
    public IntBlockBuilder endPositionEntry() {
        super.endPositionEntry();
        return this;
    }

    @Override
    public IntBlockBuilder copyFrom(Block block, int beginInclusive, int endExclusive) {
        if (block.areAllValuesNull()) {
            for (int p = beginInclusive; p < endExclusive; p++) {
                appendNull();
            }
            return this;
        }
        return copyFrom((IntBlock) block, beginInclusive, endExclusive);
    }

    /**
     * Copy the values in {@code block} from {@code beginInclusive} to
     * {@code endExclusive} into this builder.
     * <p>
     *     For single-position copies see {@link #copyFrom(IntBlock, int)}.
     * </p>
     */
    @Override
    public IntBlockBuilder copyFrom(IntBlock block, int beginInclusive, int endExclusive) {
        if (endExclusive > block.getPositionCount()) {
            throw new IllegalArgumentException("can't copy past the end [" + endExclusive + " > " + block.getPositionCount() + "]");
        }
        IntVector vector = block.asVector();
        if (vector != null) {
            copyFromVector(vector, beginInclusive, endExclusive);
        } else {
            copyFromBlock(block, beginInclusive, endExclusive);
        }
        return this;
    }

    private void copyFromBlock(IntBlock block, int beginInclusive, int endExclusive) {
        // Tested once per call rather than per position: the clean loop is unchanged.
        if (block.mayHaveNullElements()) {
            for (int p = beginInclusive; p < endExclusive; p++) {
                copyKeepingNullElements(block, p);
            }
            return;
        }
        for (int p = beginInclusive; p < endExclusive; p++) {
            copyValues(block, p);
        }
    }

    private void copyFromVector(IntVector vector, int beginInclusive, int endExclusive) {
        int count = endExclusive - beginInclusive;
        if (count == 0) {
            return;
        }
        ensureCapacity(count);
        vector.copyTo(beginInclusive, values, valueCount, count);
        hasNonNullValue = true;
        valueCount += count;
        updatePositions(count);
    }

    /**
     * Copy the values in {@code block} at {@code position}. If this position
     * has a single value, this'll copy a single value. If this positions has
     * many values, it'll copy all of them. If this is {@code null}, then it'll
     * copy the {@code null}.
     * <p>
     *     Note that there isn't a version of this method on {@link Block.Builder} that takes
     *     {@link Block}. That'd be quite slow, running position by position. And it's important
     *     to know if you are copying {@link BytesRef}s so you can have the scratch.
     * </p>
     */
    @Override
    public IntBlockBuilder copyFrom(IntBlock block, int position) {
        if (block.mayHaveNullElements()) {
            return copyKeepingNullElements(block, position);
        }
        return copyValues(block, position);
    }

    /** {@link #copyFrom(IntBlock, int)} for a block without {@code null} elements. */
    private IntBlockBuilder copyValues(IntBlock block, int position) {
        if (block.isNull(position)) {
            appendNull();
            return this;
        }
        int count = block.getValueCount(position);
        int i = block.getFirstValueIndex(position);
        if (count == 1) {
            appendInt(block.getInt(i++));
            return this;
        }
        beginPositionEntry();
        for (int v = 0; v < count; v++) {
            appendInt(block.getInt(i++));
        }
        endPositionEntry();
        return this;
    }

    /**
     * Copies position {@code position} with its {@code null} elements in place. A single slot that is a {@code null}
     * element stays {@code [null]}, an entry, rather than becoming a {@code null} position.
     */
    private IntBlockBuilder copyKeepingNullElements(IntBlock block, int position) {
        if (block.isNull(position)) {
            return appendNull();
        }
        return appendSlots(block, block.getFirstValueIndex(position), block.getValueCount(position));
    }

    @Override
    public IntBlockBuilder appendSlots(IntBlock block, int first, int count) {
        assert count > 0 : "a position needs at least one slot; use appendNull for a null position";
        if (count == 1 && block.isNullElement(first) == false) {
            return appendInt(block.getInt(first));
        }
        beginPositionEntry();
        for (int v = first; v < first + count; v++) {
            if (block.isNullElement(v)) {
                appendNullElement();
            } else {
                appendInt(block.getInt(v));
            }
        }
        return endPositionEntry();
    }

    @Override
    public IntBlockBuilder mvOrdering(Block.MvOrdering mvOrdering) {
        this.mvOrdering = mvOrdering;
        return this;
    }

    @Override
    public long estimatedBytes() {
        return isReleased() ? 0 : estimatedBytes - extraPooledBytes;
    }

    private IntBlock buildBigArraysBlock() {
        /*
         * Keep ownership of the BigArray until adjustBreaker succeeds. If it throws after
         * wrapping, release the array here; the incomplete block is abandoned without close
         * so we do not need BigArrayBlock.closeInternal's overhead debit on the failure path.
         */
        IntArray array = blockFactory.bigArrays().newIntArray(valueCount, false);
        try {
            for (int i = 0; i < valueCount; i++) {
                array.set(i, values[i]);
            }
            final IntBlock theBlock;
            if (isDense() && singleValued() && hasNullElements() == false) {
                theBlock = new IntBigArrayVector(array, positionCount, blockFactory).asBlock();
            } else {
                theBlock = new IntBigArrayBlock(
                    array, // stylecheck
                    positionCount,
                    firstValueIndexes,
                    nullsMask,
                    elementNulls,
                    mvOrdering,
                    blockFactory
                );
            }
            /*
             * Update the breaker with the actual bytes used.
             * We pass false below even though we've used the bytes. That's weird,
             * but if we break here we will throw away the used memory, letting
             * it be deallocated. The exception will bubble up and the builder will
             * still technically be open, meaning the calling code should close it
             * which will return all used memory to the breaker.
             */
            blockFactory.adjustBreaker(theBlock.ramBytesUsed() - estimatedBytes - array.ramBytesUsed());
            array = null; // ownership transferred to theBlock
            return theBlock;
        } finally {
            Releasables.close(array);
        }
    }

    @Override
    public IntBlock build() {
        try {
            finish();
            IntBlock theBlock;
            if (hasNonNullValue && positionCount == 1 && valueCount == 1 && hasNullElements() == false) {
                theBlock = blockFactory.newConstantIntBlockWith(values[0], 1, estimatedBytes);
            } else if (estimatedBytes > blockFactory.maxPrimitiveArrayBytes()) {
                theBlock = buildBigArraysBlock();
            } else if (isDense() && singleValued() && hasNullElements() == false) {
                theBlock = blockFactory.newIntArrayVector(values, positionCount, estimatedBytes).asBlock();
            } else if (hasNullElements()) {
                theBlock = blockFactory.newIntArrayBlockWithNullElements(
                    values, // stylecheck
                    positionCount,
                    firstValueIndexes,
                    nullsMask,
                    elementNulls,
                    estimatedBytes
                );
            } else {
                theBlock = blockFactory.newIntArrayBlock(
                    values, // stylecheck
                    positionCount,
                    firstValueIndexes,
                    nullsMask,
                    mvOrdering,
                    estimatedBytes
                );
            }
            if (enablePooling) {
                theBlock.enablePooling();
            }
            built();
            return theBlock;
        } catch (CircuitBreakingException e) {
            close();
            throw e;
        }
    }
}
