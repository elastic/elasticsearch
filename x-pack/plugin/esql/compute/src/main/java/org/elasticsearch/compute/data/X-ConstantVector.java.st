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
import org.elasticsearch.common.bytes.PagedBytesCursor;
$endif$
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.ReleasableIterator;

import java.util.Arrays;
// end generated imports

/**
 * Vector implementation that stores a constant $type$ value.
 * This class is generated. Edit {@code X-ConstantVector.java.st} instead.
 */
public final class Constant$Type$Vector extends AbstractVector implements $Type$Vector {

$if(BytesRef)$
    static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(ConstantBytesRefVector.class) + RamUsageEstimator
        .shallowSizeOfInstance(BytesRef.class);
$else$
    static final long RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(Constant$Type$Vector.class);
$endif$

    private final $type$ value;

    Constant$Type$Vector($type$ value, int positionCount, BlockFactory blockFactory) {
        super(positionCount, blockFactory);
        this.value = value;
    }

    @Override
$if(BytesRef)$
    public BytesRef getBytesRef(int position, BytesRef scratch) {
        scratch.bytes = value.bytes;
        scratch.offset = value.offset;
        scratch.length = value.length;
        return scratch;
$else$
    public $type$ get$Type$(int position) {
        return value;
$endif$
    }

$if(BytesRef)$
    @Override
    public PagedBytesCursor get(int position, PagedBytesCursor scratch) {
        scratch.init(value.bytes, value.offset, value.length);
        return scratch;
    }

$else$
    @Override
    public void copyTo(int srcPosition, $type$[] dst, int dstPosition, int length) {
        Arrays.fill(dst, dstPosition, dstPosition + length, value);
    }
$endif$

    @Override
    public $Type$Block asBlock() {
        return new $Type$VectorBlock(this);
    }

$if(BytesRef)$
    @Override
    public OrdinalBytesRefVector asOrdinals() {
        return null;
    }

    @Override
    public long estimateTotalValueBytes() {
        return (long) getPositionCount() * value.length;
    }
$endif$

    @Override
    public int valueMaxByteSize() {
$if(BytesRef)$
        return getPositionCount() == 0 ? 0 : value.length;
$else$
        return $BYTES$;
$endif$
    }

    @Override
    public $Type$Vector filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        return blockFactory().newConstant$Type$Vector(value, length);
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
$if(BytesRef)$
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
$else$
        try ($Type$Block.Builder builder = blockFactory().new$Type$BlockBuilder(getPositionCount())) {
            // TODO if X-ArrayBlock used BooleanVector for it's null mask then we could shuffle references here.
            for (int p = 0; p < getPositionCount(); p++) {
                if (mask.getBoolean(p)) {
                    builder.append$Type$(value);
                } else {
                    builder.appendNull();
                }
            }
            return builder.build();
        }
$endif$
    }

    @Override
    public ReleasableIterator<$Type$Block> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        if (positions.getPositionCount() == 0) {
            return ReleasableIterator.empty();
        }
        IntVector positionsVector = positions.asVector();
        if (positionsVector == null) {
            return new $Type$Lookup(asBlock(), positions, targetBlockSize);
        }
        int min = positionsVector.min();
        if (min < 0) {
            throw new IllegalArgumentException("invalid position [" + min + "]");
        }
        if (min > getPositionCount()) {
            return ReleasableIterator.single(($Type$Block) positions.blockFactory().newConstantNullBlock(positions.getPositionCount()));
        }
        if (positionsVector.max() < getPositionCount()) {
            return ReleasableIterator.single(positions.blockFactory().newConstant$Type$BlockWith(value, positions.getPositionCount()));
        }
        return new $Type$Lookup(asBlock(), positions, targetBlockSize);
    }

$if(int)$
    /**
     * The minimum value in the block.
     */
    @Override
    public int min() {
        return value;
    }

    /**
     * The maximum value in the block.
     */
    @Override
    public int max() {
        return value;
    }

$elseif(boolean)$
    /**
     * Are all values {@code true}? This will scan all values to check and always answer accurately.
     */
    @Override
    public boolean allTrue() {
        return value;
    }

    /**
     * Are all values {@code false}? This will scan all values to check and always answer accurately.
     */
    @Override
    public boolean allFalse() {
        return value == false;
    }
$endif$

    @Override
    public $Type$Vector slice(int beginInclusive, int endExclusive) {
        if (beginInclusive == 0 && endExclusive == getPositionCount()) {
            incRef();
            return this;
        }
        return blockFactory().newConstant$Type$Vector(value, endExclusive - beginInclusive);
    }

    @Override
    public ElementType elementType() {
        return ElementType.$TYPE$;
    }

    @Override
    public boolean isConstant() {
        return true;
    }

    @Override
    public $Type$Vector deepCopy(BlockFactory blockFactory) {
        return blockFactory.newConstant$Type$Vector(value, getPositionCount());
    }

$if(BytesRef)$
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

$else$
    @Override
    public long ramBytesUsed() {
        return RAM_BYTES_USED;
    }

$endif$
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

    public String toString() {
        return getClass().getSimpleName() + "[positions=" + getPositionCount() + ", value=" + value + ']';
    }
}
