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
$if(BytesRef)$
import org.elasticsearch.common.bytes.PagedBytesCursor;
$endif$
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
$if(BytesRef)$
$else$
import java.util.BitSet;
$endif$
import java.util.stream.Collectors;
import java.util.stream.IntStream;
// end generated imports

/**
 * Vector implementation that stores an array of $type$ values.
$if(BytesRef)$
 * Does not take ownership of the given {@link BytesRefArray} and does not adjust circuit breakers to account for it.
$endif$
 * This class is generated. Edit {@code X-ArrayVector.java.st} instead.
 */
public final class $Type$ArrayVector extends AbstractVector implements $Type$Vector {

    static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance($Type$ArrayVector.class)
        // TODO: remove these extra bytes once `asBlock` returns a block with a separate reference to the vector.
        + RamUsageEstimator.shallowSizeOfInstance($Type$VectorBlock.class)
        // TODO: remove this if/when we account for memory used by Pages
        + Block.PAGE_MEM_OVERHEAD_PER_BLOCK;

$if(BytesRef)$
    private final BytesRefArray values;

$else$
    private final $type$[] values;
$endif$

$if(int)$
    /**
     * The minimum value in the block.
     */
    private Integer min;

    /**
     * The minimum value in the block.
     */
    private Integer max;
$endif$

$if(int||long||double)$
    private boolean pooled;

$endif$
    $Type$ArrayVector($if(BytesRef)$BytesRefArray$else$$type$[]$endif$ values, int positionCount, BlockFactory blockFactory) {
        super(positionCount, blockFactory);
        this.values = values;
    }

    static $Type$ArrayVector readArrayVector(int positions, StreamInput in, BlockFactory blockFactory) throws IOException {
$if(BytesRef)$
        final BytesRefArray values = new BytesRefArray(in, blockFactory.bigArrays());
        boolean success = false;
        try {
            final var block = new BytesRefArrayVector(values, positions, blockFactory);
            blockFactory.adjustBreaker(block.ramBytesUsed() - values.bigArraysRamBytesUsed());
            success = true;
            return block;
        } finally {
            if (success == false) {
                values.close();
            }
        }
$else$
        final long preAdjustedBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) positions * $BYTES$;
        blockFactory.adjustBreaker(preAdjustedBytes);
        boolean success = false;
        try {
            $type$[] values = new $type$[positions];
            for (int i = 0; i < positions; i++) {
                values[i] = in.read$Type$();
            }
            final var block = new $Type$ArrayVector(values, positions, blockFactory);
            blockFactory.adjustBreaker(block.ramBytesUsed() - preAdjustedBytes);
            success = true;
            return block;
        } finally {
            if (success == false) {
                blockFactory.adjustBreaker(-preAdjustedBytes);
            }
        }
$endif$
    }

    void writeArrayVector(int positions, StreamOutput out) throws IOException {
$if(BytesRef)$
        values.writeTo(out);
$elseif(boolean)$
        // TODO: One bit for each boolean
        for (int i = 0; i < positions; i++) {
            out.writeBoolean(values[i]);
        }
$else$
        for (int i = 0; i < positions; i++) {
            out.write$Type$(values[i]);
        }
$endif$
    }

    @Override
    public $Type$Block asBlock() {
        return new $Type$VectorBlock(this);
    }

$if(BytesRef)$
    @Override
    public OrdinalBytesRefVector asOrdinals() {
        return null;
    }
$endif$

$if(BytesRef)$
    @Override
    public BytesRef getBytesRef(int position, BytesRef dest) {
        return values.get(position, dest);
    }

    @Override
    public PagedBytesCursor get(int position, PagedBytesCursor scratch) {
        return values.get(position, scratch);
    }

    /**
     * Whether {@code predicate} accepts any contiguous run of the bytes backing this vector's values. See
     * {@link BytesRefArray#anyBackingRun} for the caveats: runs can split a value and ignore value boundaries,
     * so this is only suitable for per-byte questions such as "is this byte present anywhere".
     */
    public boolean anyBackingRun(BytesRefArray.BackingRunPredicate predicate) {
        return values.anyBackingRun(predicate);
    }

$else$
    @Override
    public $type$ get$Type$(int position) {
        return values[position];
    }

    @Override
    public void copyTo(int srcPosition, $type$[] dst, int dstPosition, int length) {
        System.arraycopy(values, srcPosition, dst, dstPosition, length);
    }
$endif$

    @Override
    public int valueMaxByteSize() {
$if(BytesRef)$
        return values.valueMaxByteSize();
$else$
        return $BYTES$;
$endif$
    }

$if(BytesRef)$
    @Override
    public long estimateTotalValueBytes() {
        // The array sums its values as they are appended. When it holds more than this vector, scale its average.
        final long size = values.size();
        return size == getPositionCount() || size == 0 ? values.totalBytes() : values.totalBytes() * getPositionCount() / size;
    }
$endif$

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
    $if(BytesRef)$
        final var scratch = new BytesRef();
    $endif$
        try ($Type$Vector.Builder builder = blockFactory().new$Type$VectorBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                int pos = positions[i];
            $if(BytesRef)$
                builder.append$Type$(values.get(pos, scratch));
            $else$
                builder.append$Type$(values[pos]);
            $endif$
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
$if(BytesRef)$
        BytesRef scratch = new BytesRef();
        try ($Type$Block.Builder builder = blockFactory().new$Type$BlockBuilder(getPositionCount())) {
            for (int p = 0; p < getPositionCount(); p++) {
                if (mask.getBoolean(p)) {
                    builder.append$Type$(get$Type$(p, scratch));
                } else {
                    builder.appendNull();
                }
            }
            return builder.build();
        }
$else$
        int positionCount = getPositionCount();
        long reserved = BlockRamUsageEstimator.sizeOfBitSet(positionCount);
        blockFactory().adjustBreaker(reserved);
        try {
            BitSet nulls = new BitSet(positionCount);
            int nullCount = 0;
            for (int p = 0; p < positionCount; p++) {
                if (mask.getBoolean(p) == false) {
                    nulls.set(p);
                    nullCount++;
                }
            }
            if (nullCount == 0) {
                incRef();
                return new $Type$VectorBlock(this);
            }
            if (nullCount == positionCount) {
                return ($Type$Block) blockFactory().newConstantNullBlock(positionCount);
            }
            $Type$ArrayBlock result = new $Type$ArrayBlock(this, positionCount, null, nulls, Block.MvOrdering.UNORDERED);
            blockFactory().adjustBreaker(result.ramBytesUsedOnlyBlock() - reserved);
            reserved = 0;
            // incRef after adjusting the breaker so we don't leak the vector if the breaker trips.
            incRef();
            return result;
        } finally {
            if (reserved != 0) {
                blockFactory().adjustBreaker(-reserved);
            }
        }
$endif$
    }

    @Override
    public ReleasableIterator<$Type$Block> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        return new $Type$Lookup(asBlock(), positions, targetBlockSize);
    }

$if(BytesRef)$
    /**
     * Estimates the RAM usage of this vector, applying an overestimate multiplier when the
     * average value length exceeds {@code overestimateThreshold}. This compensates for heap
     * overhead that {@link RamUsageEstimator} does not track, such as page-level waste in
     * {@link BytesRefArray} when loading large text fields from {@code _source}.
     */
    public static long ramBytesEstimated(BytesRefArray values, long overestimateThreshold, double overestimateFactor) {
        long valuesSize = RamUsageEstimator.sizeOf(values);
        if (values.size() > 0 && valuesSize / values.size() > overestimateThreshold) {
            valuesSize = Math.round(valuesSize * overestimateFactor);
        }
        return BASE_RAM_BYTES_USED + valuesSize;
    }

$else$
    public static long ramBytesEstimated($if(BytesRef)$BytesRefArray$else$$type$[]$endif$ values) {
        return BASE_RAM_BYTES_USED + RamUsageEstimator.sizeOf(values);
    }

$endif$
    @Override
    public $Type$Vector slice(int beginInclusive, int endExclusive) {
        if (beginInclusive == 0 && endExclusive == getPositionCount()) {
            incRef();
            return this;
        }
$if(BytesRef)$
        var scratch = new BytesRef();
        try ($Type$Vector.Builder builder = blockFactory().new$Type$VectorBuilder(endExclusive - beginInclusive)) {
            for (int i = beginInclusive; i < endExclusive; i++) {
                builder.appendBytesRef(getBytesRef(i, scratch));
            }
            return builder.build();
        }
$else$
        try ($Type$Vector.FixedBuilder builder = blockFactory().new$Type$VectorFixedBuilder(endExclusive - beginInclusive)) {
            for (int i = beginInclusive; i < endExclusive; i++) {
                builder.append$Type$(get$Type$(i));
            }
            return builder.build();
        }
$endif$
    }

$if(int)$
    /**
     * The minimum value in the block.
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
     * The maximum value in the block.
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

    /**
     * The sum of all values in the vector. The sum of at most {@code Integer.MAX_VALUE} {@code int}s
     * always fits in a {@code long} (its magnitude stays below {@code 2^62}), so no overflow check is
     * needed. Only the first {@link #getPositionCount()} entries of the backing array are summed, since
     * the array can be longer than the position count. The loop is deliberately a plain widening
     * accumulation so the JIT can auto-vectorize it; even when it does not, it is cheaper than
     * checking for overflow on every element. This is not cached, as it is expected to be called once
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

$elseif(boolean)$
    /**
     * Are all values {@code true}? This will scan all values to check and always answer accurately.
     */
    @Override
    public boolean allTrue() {
        for (int i = 0; i < getPositionCount(); i++) {
            if (values[i] == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Are all values {@code false}? This will scan all values to check and always answer accurately.
     */
    @Override
    public boolean allFalse() {
        for (int i = 0; i < getPositionCount(); i++) {
            if (values[i]) {
                return false;
            }
        }
        return true;
    }
$endif$

    @Override
    public long ramBytesUsed() {
$if(BytesRef)$
        return ramBytesEstimated(values, blockFactory().bytesRefRamOverestimateThreshold(), blockFactory().bytesRefRamOverestimateFactor());
$else$
        return ramBytesEstimated(values);
$endif$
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
$if(BytesRef)$
        return getClass().getSimpleName() + "[positions=" + getPositionCount() + ']';
$else$
        String valuesString = IntStream.range(0, getPositionCount())
            .limit(10)
            .mapToObj(n -> String.valueOf(values[n]))
            .collect(Collectors.joining(", ", "[", getPositionCount() > 10 ? ", ...]" : "]"));
        return getClass().getSimpleName() + "[positions=" + getPositionCount() + ", values=" + valuesString + ']';
$endif$
    }

$if(BytesRef)$
    @Override
    public void closeInternal() {
        // The circuit breaker that tracks the values {@link BytesRefArray} is adjusted outside
        // of this class.
        blockFactory().adjustBreaker(-ramBytesUsed() + values.bigArraysRamBytesUsed());
        Releasables.closeExpectNoException(values);
    }
$elseif(int||long||double)$
    @Override
    public void enablePooling() {
        pooled = true;
    }

    @Override
    protected void closeInternal() {
        if (pooled && blockFactory().hasLocalPool()) {
            blockFactory().adjustBreaker(-(ramBytesUsed() - LocalArrayPool.usedBytesFor$Type$s(values.length)));
            blockFactory().recycle$Type$s(values);
        } else {
            super.closeInternal();
        }
    }
$endif$
}
