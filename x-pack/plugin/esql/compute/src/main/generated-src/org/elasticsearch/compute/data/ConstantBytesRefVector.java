/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

// begin generated imports
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.PagedBytesCursor;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.ReleasableIterator;

import java.util.Arrays;
// end generated imports

/**
 * Vector implementation that stores a constant BytesRef value.
 * This class is generated. Edit {@code X-ConstantVector.java.st} instead.
 */
public final class ConstantBytesRefVector extends AbstractVector implements BytesRefVector {

    static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(ConstantBytesRefVector.class) + RamUsageEstimator
        .shallowSizeOfInstance(BytesRef.class);
    private final BytesRef value;

    ConstantBytesRefVector(BytesRef value, int positionCount, BlockFactory blockFactory) {
        super(positionCount, blockFactory);
        this.value = value;
    }

    @Override
    public BytesRef getBytesRef(int position, BytesRef scratch) {
        scratch.bytes = value.bytes;
        scratch.offset = value.offset;
        scratch.length = value.length;
        return scratch;
    }

    @Override
    public PagedBytesCursor get(int position, PagedBytesCursor scratch) {
        scratch.init(value.bytes, value.offset, value.length);
        return scratch;
    }

    @Override
    public BytesRefBlock asBlock() {
        return new BytesRefVectorBlock(this);
    }

    @Override
    public OrdinalBytesRefVector asOrdinals() {
        return null;
    }

    @Override
    public long estimateTotalValueBytes() {
        return (long) getPositionCount() * value.length;
    }

    @Override
    public int valueMaxByteSize() {
        return getPositionCount() == 0 ? 0 : value.length;
    }

    @Override
    public BytesRefVector filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        return blockFactory().newConstantBytesRefVector(value, length);
    }

    @Override
    public BytesRefBlock keepMask(BooleanVector mask) {
        if (getPositionCount() == 0) {
            incRef();
            return new BytesRefVectorBlock(this);
        }
        if (mask.isConstant()) {
            if (mask.getBoolean(0)) {
                incRef();
                return new BytesRefVectorBlock(this);
            }
            return (BytesRefBlock) blockFactory().newConstantNullBlock(getPositionCount());
        }
        IntBlock ordinals = null;
        BytesRefVector bytes = null;
        try {
            try (IntVector unmaskedOrdinals = blockFactory().newConstantIntVector(0, getPositionCount())) {
                ordinals = unmaskedOrdinals.keepMask(mask);
            }
            bytes = blockFactory().newConstantBytesRefVector(value, getPositionCount());
            OrdinalBytesRefBlock result = new OrdinalBytesRefBlock(ordinals, bytes);
            ordinals = null;
            bytes = null;
            return result;
        } finally {
            Releasables.close(ordinals, bytes);
        }
    }

    @Override
    public ReleasableIterator<BytesRefBlock> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        if (positions.getPositionCount() == 0) {
            return ReleasableIterator.empty();
        }
        IntVector positionsVector = positions.asVector();
        if (positionsVector == null) {
            return new BytesRefLookup(asBlock(), positions, targetBlockSize);
        }
        int min = positionsVector.min();
        if (min < 0) {
            throw new IllegalArgumentException("invalid position [" + min + "]");
        }
        if (min > getPositionCount()) {
            return ReleasableIterator.single((BytesRefBlock) positions.blockFactory().newConstantNullBlock(positions.getPositionCount()));
        }
        if (positionsVector.max() < getPositionCount()) {
            return ReleasableIterator.single(positions.blockFactory().newConstantBytesRefBlockWith(value, positions.getPositionCount()));
        }
        return new BytesRefLookup(asBlock(), positions, targetBlockSize);
    }

    @Override
    public BytesRefVector slice(int beginInclusive, int endExclusive) {
        if (beginInclusive == 0 && endExclusive == getPositionCount()) {
            incRef();
            return this;
        }
        return blockFactory().newConstantBytesRefVector(value, endExclusive - beginInclusive);
    }

    @Override
    public ElementType elementType() {
        return ElementType.BYTES_REF;
    }

    @Override
    public boolean isConstant() {
        return true;
    }

    @Override
    public BytesRefVector deepCopy(BlockFactory blockFactory) {
        return blockFactory.newConstantBytesRefVector(value, getPositionCount());
    }

    public static long ramBytesUsedWithLength(BytesRef value) {
        return BASE_RAM_BYTES_USED + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + value.length);
    }

    /**
     * Estimates the RAM usage of this vector, applying an overestimate multiplier when the
     * value's byte length exceeds {@code overestimateThreshold}. This compensates for heap
     * overhead that {@link RamUsageEstimator} does not track, such as when loading large text
     * fields from {@code _source}.
     */
    public static long ramBytesEstimated(BytesRef value, long overestimateThreshold, double overestimateFactor) {
        return ramBytesEstimated(value.length, overestimateThreshold, overestimateFactor);
    }

    /**
     * Estimates the RAM usage of a vector holding a value of {@code length} bytes, the same way as
     * {@link #ramBytesEstimated(BytesRef, long, double)}. For reserving memory before the value is copied.
     */
    public static long ramBytesEstimated(int length, long overestimateThreshold, double overestimateFactor) {
        long valueBytes = RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length);
        if (length > overestimateThreshold) {
            valueBytes = Math.round(valueBytes * overestimateFactor);
        }
        return BASE_RAM_BYTES_USED + valueBytes;
    }

    @Override
    public long ramBytesUsed() {
        return ramBytesEstimated(value, blockFactory().bytesRefRamOverestimateThreshold(), blockFactory().bytesRefRamOverestimateFactor());
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof BytesRefVector that) {
            return BytesRefVector.equals(this, that);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return BytesRefVector.hash(this);
    }

    public String toString() {
        return getClass().getSimpleName() + "[positions=" + getPositionCount() + ", value=" + value + ']';
    }
}
