/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

// begin generated imports
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.ReleasableIterator;

import java.util.stream.Collectors;
import java.util.stream.IntStream;
// end generated imports

/**
 * {@link LongVector} that stores its values in a narrower {@code short[]} array than the element type.
 * <p>
 * The element type stays {@code long}, so operators see the same interface as for {@link LongArrayVector}
 * and only the storage class changes. Reading a value widens it, which is a single instruction on the JVM.
 * Values are stored as they are: signed and with no offset. Nothing is checked on construction, so callers must
 * only build this vector from values that were narrowed to {@code short} without loss.
 * </p>
 * <p>
 * {@link #filter}, a partial {@link #slice} and {@link #deepCopy} keep the narrow storage. Narrowness is lost by
 * {@link #keepMask} with a non-constant mask and when the vector is serialized, which produce plain
 * {@link LongArrayVector}s or blocks, as narrow blocks and a wire format for them are not implemented.
 * </p>
 * This class is generated. Edit {@code X-NarrowArrayVector.java.st} instead.
 */
public final class LongShortArrayVector extends AbstractVector implements LongVector {

    static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(LongShortArrayVector.class)
        // TODO: remove these extra bytes once `asBlock` returns a block with a separate reference to the vector.
        + RamUsageEstimator.shallowSizeOfInstance(LongVectorBlock.class)
        // TODO: remove this if/when we account for memory used by Pages
        + Block.PAGE_MEM_OVERHEAD_PER_BLOCK;

    private final short[] values;

    LongShortArrayVector(short[] values, int positionCount, BlockFactory blockFactory) {
        super(positionCount, blockFactory);
        assert positionCount <= values.length : "positionCount [" + positionCount + "] exceeds values [" + values.length + "]";
        this.values = values;
    }

    @Override
    public LongBlock asBlock() {
        return new LongVectorBlock(this);
    }

    @Override
    public long getLong(int position) {
        return values[position];
    }

    @Override
    public void copyTo(int srcPosition, long[] dst, int dstPosition, int length) {
        for (int i = 0; i < length; i++) {
            dst[dstPosition + i] = values[srcPosition + i];
        }
    }

    /**
     * The width of a value as seen by readers, which is the width of the element type and not of the backing array.
     */
    @Override
    public int valueMaxByteSize() {
        return Long.BYTES;
    }

    @Override
    public ElementType elementType() {
        return ElementType.LONG;
    }

    @Override
    public boolean isConstant() {
        return false;
    }

    /**
     * Keeps the narrow storage: the values are copied into a new {@code short[]} of the output length and not
     * through the builders, which would widen them to {@code long[]}.
     */
    @Override
    public LongVector filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        final BlockFactory blockFactory = blockFactory();
        final long preAdjustedBytes = blockFactory.preAdjustBreakerForShort(length);
        boolean success = false;
        try {
            short[] filtered = new short[length];
            for (int i = 0; i < length; i++) {
                filtered[i] = values[positions[offset + i]];
            }
            LongVector result = blockFactory.newLongArrayVector(filtered, length, preAdjustedBytes);
            success = true;
            return result;
        } finally {
            if (success == false) {
                blockFactory.adjustBreaker(-preAdjustedBytes);
            }
        }
    }

    @Override
    public LongBlock keepMask(BooleanVector mask) {
        if (getPositionCount() == 0) {
            incRef();
            return new LongVectorBlock(this);
        }
        if (mask.isConstant()) {
            if (mask.getBoolean(0)) {
                incRef();
                return new LongVectorBlock(this);
            }
            return (LongBlock) blockFactory().newConstantNullBlock(getPositionCount());
        }
        try (LongBlock.Builder builder = blockFactory().newLongBlockBuilder(getPositionCount())) {
            for (int p = 0; p < getPositionCount(); p++) {
                if (mask.getBoolean(p)) {
                    builder.appendLong(values[p]);
                } else {
                    builder.appendNull();
                }
            }
            return builder.build();
        }
    }

    @Override
    public ReleasableIterator<LongBlock> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        return new LongLookup(asBlock(), positions, targetBlockSize);
    }

    public static long ramBytesEstimated(short[] values) {
        return BASE_RAM_BYTES_USED + RamUsageEstimator.sizeOf(values);
    }

    @Override
    public LongVector slice(int beginInclusive, int endExclusive) {
        if (beginInclusive == 0 && endExclusive == getPositionCount()) {
            incRef();
            return this;
        }
        // Keep the narrow storage, as in filter.
        return copyOfRange(blockFactory(), beginInclusive, endExclusive - beginInclusive);
    }

    /**
     * Keeps the narrow storage, as {@link #filter} and {@link #slice} do. The copy does not share the backing array with
     * this vector and is accounted for in the breaker of the given {@code blockFactory}.
     */
    @Override
    public LongVector deepCopy(BlockFactory blockFactory) {
        return copyOfRange(blockFactory, 0, getPositionCount());
    }

    /**
     * Copies {@code length} values starting at {@code beginInclusive} into a new {@code short[]}, so the result keeps
     * the width of this vector. The breaker is charged for the new array before it is allocated, and the charge is
     * given back if anything fails before the vector takes it over.
     */
    private LongVector copyOfRange(BlockFactory blockFactory, int beginInclusive, int length) {
        final long preAdjustedBytes = blockFactory.preAdjustBreakerForShort(length);
        boolean success = false;
        try {
            short[] copy = new short[length];
            System.arraycopy(values, beginInclusive, copy, 0, length);
            LongVector result = blockFactory.newLongArrayVector(copy, length, preAdjustedBytes);
            success = true;
            return result;
        } finally {
            if (success == false) {
                blockFactory.adjustBreaker(-preAdjustedBytes);
            }
        }
    }

    /**
     * The sum of all values in the vector. Every value fits in at most 32 bits, so the sum of at most
     * {@code Integer.MAX_VALUE} of them always fits in a {@code long} (its magnitude stays below {@code 2^62})
     * and no overflow check is needed. Only the first {@link #getPositionCount()} entries of the backing array
     * are summed, since the array can be longer than the position count. The loop is a plain widening
     * accumulation so the JIT can auto-vectorize it. This is not cached, as it is expected to be called once
     * per vector.
     */
    public long sum() {
        final int size = getPositionCount();
        long sum = 0;
        for (int i = 0; i < size; i++) {
            sum += values[i];
        }
        return sum;
    }

    @Override
    public long ramBytesUsed() {
        return ramBytesEstimated(values);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof LongVector that) {
            return LongVector.equals(this, that);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return LongVector.hash(this);
    }

    @Override
    public String toString() {
        String valuesString = IntStream.range(0, getPositionCount())
            .limit(10)
            .mapToObj(n -> String.valueOf(values[n]))
            .collect(Collectors.joining(", ", "[", getPositionCount() > 10 ? ", ...]" : "]"));
        return getClass().getSimpleName() + "[positions=" + getPositionCount() + ", values=" + valuesString + ']';
    }
}
