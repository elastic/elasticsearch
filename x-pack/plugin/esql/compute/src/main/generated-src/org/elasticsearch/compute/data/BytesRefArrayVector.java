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
import org.elasticsearch.common.bytes.PagedBytesCursor;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
// end generated imports

/**
 * Vector implementation that stores an array of BytesRef values.
 * Does not take ownership of the given {@link BytesRefArray} and does not adjust circuit breakers to account for it.
 * This class is generated. Edit {@code X-ArrayVector.java.st} instead.
 */
public final class BytesRefArrayVector extends AbstractVector implements BytesRefVector {

    static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(BytesRefArrayVector.class)
        // TODO: remove these extra bytes once `asBlock` returns a block with a separate reference to the vector.
        + RamUsageEstimator.shallowSizeOfInstance(BytesRefVectorBlock.class)
        // TODO: remove this if/when we account for memory used by Pages
        + Block.PAGE_MEM_OVERHEAD_PER_BLOCK;

    private final BytesRefArray values;

    BytesRefArrayVector(BytesRefArray values, int positionCount, BlockFactory blockFactory) {
        super(positionCount, blockFactory);
        this.values = values;
    }

    static BytesRefArrayVector readArrayVector(int positions, StreamInput in, BlockFactory blockFactory) throws IOException {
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
    }

    void writeArrayVector(int positions, StreamOutput out) throws IOException {
        values.writeTo(out);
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

    @Override
    public int valueMaxByteSize() {
        return values.valueMaxByteSize();
    }

    // A null result lets the enclosing block retain itself, including its position metadata.
    BytesRefArray compactValues() {
        BytesRefArray compact = values.compact();
        if (compact == values) {
            compact.close();
            return null;
        }
        return compact;
    }

    static BytesRefVector compactIfNeeded(BytesRefVector vector) {
        if (vector instanceof BytesRefArrayVector array) {
            BytesRefArray compactedValues = array.compactValues();
            if (compactedValues != null) {
                boolean success = false;
                try {
                    var result = vector.blockFactory().newBytesRefArrayVector(compactedValues, vector.getPositionCount());
                    success = true;
                    return result;
                } finally {
                    if (success == false) {
                        compactedValues.close();
                    }
                }
            }
        }
        return null;
    }

    @Override
    public long estimateTotalValueBytes() {
        // The array sums its values as they are appended. When it holds more than this vector, scale its average.
        final long size = values.size();
        return size == getPositionCount() || size == 0 ? values.totalBytes() : values.totalBytes() * getPositionCount() / size;
    }

    @Override
    public ElementType elementType() {
        return ElementType.BYTES_REF;
    }

    @Override
    public boolean isConstant() {
        return false;
    }

    @Override
    public BytesRefVector filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        final var scratch = new BytesRef();
        try (BytesRefVector.Builder builder = blockFactory().newBytesRefVectorBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                int pos = positions[i];
                builder.appendBytesRef(values.get(pos, scratch));
            }
            return builder.build();
        }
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
        BytesRef scratch = new BytesRef();
        try (BytesRefBlock.Builder builder = blockFactory().newBytesRefBlockBuilder(getPositionCount())) {
            // TODO if X-ArrayBlock used BooleanVector for it's null mask then we could shuffle references here.
            for (int p = 0; p < getPositionCount(); p++) {
                if (mask.getBoolean(p)) {
                    builder.appendBytesRef(getBytesRef(p, scratch));
                } else {
                    builder.appendNull();
                }
            }
            return builder.build();
        }
    }

    @Override
    public ReleasableIterator<BytesRefBlock> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        return new BytesRefLookup(asBlock(), positions, targetBlockSize);
    }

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

    @Override
    public BytesRefVector slice(int beginInclusive, int endExclusive) {
        if (beginInclusive == 0 && endExclusive == getPositionCount()) {
            incRef();
            return this;
        }
        var scratch = new BytesRef();
        try (BytesRefVector.Builder builder = blockFactory().newBytesRefVectorBuilder(endExclusive - beginInclusive)) {
            for (int i = beginInclusive; i < endExclusive; i++) {
                builder.appendBytesRef(getBytesRef(i, scratch));
            }
            return builder.build();
        }
    }

    @Override
    public long ramBytesUsed() {
        return ramBytesEstimated(values, blockFactory().bytesRefRamOverestimateThreshold(), blockFactory().bytesRefRamOverestimateFactor());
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

    @Override
    public String toString() {
        return getClass().getSimpleName() + "[positions=" + getPositionCount() + ']';
    }

    @Override
    public void closeInternal() {
        // The circuit breaker that tracks the values {@link BytesRefArray} is adjusted outside
        // of this class.
        blockFactory().adjustBreaker(-ramBytesUsed() + values.bigArraysRamBytesUsed());
        Releasables.closeExpectNoException(values);
    }
}
