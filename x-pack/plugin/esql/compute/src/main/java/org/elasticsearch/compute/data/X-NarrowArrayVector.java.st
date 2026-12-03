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
 * {@link $Type$Vector} that stores its values in a narrower {@code $backing$[]} array than the element type.
 * <p>
 * The element type stays {@code $type$}, so operators see the same interface as for {@link $Type$ArrayVector}
 * and only the storage class changes. Reading a value widens it, which is a single instruction on the JVM.
 * Values are stored as they are: signed and with no offset. Nothing is checked on construction, so callers must
 * only build this vector from values that were narrowed to {@code $backing$} without loss.
 * </p>
 * This class is generated. Edit {@code X-NarrowArrayVector.java.st} instead.
 */
public final class $Name$ArrayVector extends AbstractVector implements $Type$Vector {

    static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance($Name$ArrayVector.class)
        // TODO: remove these extra bytes once `asBlock` returns a block with a separate reference to the vector.
        + RamUsageEstimator.shallowSizeOfInstance($Type$VectorBlock.class)
        // TODO: remove this if/when we account for memory used by Pages
        + Block.PAGE_MEM_OVERHEAD_PER_BLOCK;

    private final $backing$[] values;

$if(int)$
    /**
     * The minimum value in the vector.
     */
    private Integer min;

    /**
     * The maximum value in the vector.
     */
    private Integer max;

$endif$
    $Name$ArrayVector($backing$[] values, int positionCount, BlockFactory blockFactory) {
        super(positionCount, blockFactory);
        assert positionCount <= values.length : "positionCount [" + positionCount + "] exceeds values [" + values.length + "]";
        this.values = values;
    }

    @Override
    public $Type$Block asBlock() {
        return new $Type$VectorBlock(this);
    }

    @Override
    public $type$ get$Type$(int position) {
        return values[position];
    }

    @Override
    public void copyTo(int srcPosition, $type$[] dst, int dstPosition, int length) {
        for (int i = 0; i < length; i++) {
            dst[dstPosition + i] = values[srcPosition + i];
        }
    }

    /**
     * The width of a value as seen by readers, which is the width of the element type and not of the backing array.
     */
    @Override
    public int valueMaxByteSize() {
        return $BYTES$;
    }

    @Override
    public ElementType elementType() {
        return ElementType.$TYPE$;
    }

    @Override
    public boolean isConstant() {
        return false;
    }

    @Override
    public $Type$Vector filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        try ($Type$Vector.Builder builder = blockFactory().new$Type$VectorBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                builder.append$Type$(values[positions[i]]);
            }
            return builder.build();
        }
    }

    @Override
    public $Type$Block keepMask(BooleanVector mask) {
        if (getPositionCount() == 0) {
            incRef();
            return new $Type$VectorBlock(this);
        }
        if (mask.isConstant()) {
            if (mask.getBoolean(0)) {
                incRef();
                return new $Type$VectorBlock(this);
            }
            return ($Type$Block) blockFactory().newConstantNullBlock(getPositionCount());
        }
        try ($Type$Block.Builder builder = blockFactory().new$Type$BlockBuilder(getPositionCount())) {
            for (int p = 0; p < getPositionCount(); p++) {
                if (mask.getBoolean(p)) {
                    builder.append$Type$(values[p]);
                } else {
                    builder.appendNull();
                }
            }
            return builder.build();
        }
    }

    @Override
    public ReleasableIterator<$Type$Block> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        return new $Type$Lookup(asBlock(), positions, targetBlockSize);
    }

    public static long ramBytesEstimated($backing$[] values) {
        return BASE_RAM_BYTES_USED + RamUsageEstimator.sizeOf(values);
    }

    @Override
    public $Type$Vector slice(int beginInclusive, int endExclusive) {
        if (beginInclusive == 0 && endExclusive == getPositionCount()) {
            incRef();
            return this;
        }
        try ($Type$Vector.FixedBuilder builder = blockFactory().new$Type$VectorFixedBuilder(endExclusive - beginInclusive)) {
            for (int i = beginInclusive; i < endExclusive; i++) {
                builder.append$Type$(values[i]);
            }
            return builder.build();
        }
    }

$if(int)$
    /**
     * The minimum value in the vector.
     */
    @Override
    public int min() {
        if (min == null) {
            int v = Integer.MAX_VALUE;
            for (int i = 0; i < getPositionCount(); i++) {
                v = Math.min(v, values[i]);
            }
            min = v;
        }
        return min;
    }

    /**
     * The maximum value in the vector.
     */
    @Override
    public int max() {
        if (max == null) {
            int v = Integer.MIN_VALUE;
            for (int i = 0; i < getPositionCount(); i++) {
                v = Math.max(v, values[i]);
            }
            max = v;
        }
        return max;
    }

$endif$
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
        if (obj instanceof $Type$Vector that) {
            return $Type$Vector.equals(this, that);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return $Type$Vector.hash(this);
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
