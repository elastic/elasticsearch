/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

// begin generated imports
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.BitSet;
// end generated imports

/**
 * Block implementation that stores values in a {@link IntArrayVector}.
 * This class is generated. Edit {@code X-ArrayBlock.java.st} instead.
 */
public final class IntArrayBlock extends AbstractArrayBlock implements IntBlock {

    static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(IntArrayBlock.class);

    private final IntArrayVector vector;

    IntArrayBlock(
        int[] values,
        int positionCount,
        int[] firstValueIndexes,
        BitSet nulls,
        MvOrdering mvOrdering,
        BlockFactory blockFactory
    ) {
        this(values, positionCount, firstValueIndexes, nulls, null, mvOrdering, blockFactory);
    }

    IntArrayBlock(
        int[] values,
        int positionCount,
        int[] firstValueIndexes,
        BitSet nulls,
        BitSet elementNulls,
        MvOrdering mvOrdering,
        BlockFactory blockFactory
    ) {
        this(
            new IntArrayVector(values, firstValueIndexes == null ? positionCount : firstValueIndexes[positionCount], blockFactory),
            positionCount,
            firstValueIndexes,
            nulls,
            elementNulls,
            mvOrdering
        );
    }

    private IntArrayBlock(
        IntArrayVector vector, // stylecheck
        int positionCount,
        int[] firstValueIndexes,
        BitSet nulls,
        BitSet elementNulls,
        MvOrdering mvOrdering
    ) {
        super(positionCount, firstValueIndexes, nulls, elementNulls, mvOrdering);
        this.vector = vector;
        assert firstValueIndexes == null
            ? vector.getPositionCount() == getPositionCount()
            : firstValueIndexes[getPositionCount()] == vector.getPositionCount();
    }

    static IntArrayBlock readArrayBlock(BlockFactory blockFactory, BlockStreamInput in) throws IOException {
        final SubFields sub = new SubFields(blockFactory, in);
        IntArrayVector vector = null;
        boolean success = false;
        try {
            vector = IntArrayVector.readArrayVector(sub.vectorPositions(), in, blockFactory);
            var block = new IntArrayBlock(vector, sub.positionCount, sub.firstValueIndexes, sub.nullsMask, null, sub.mvOrdering);
            blockFactory.adjustBreaker(block.ramBytesUsed() - vector.ramBytesUsed() - sub.bytesReserved);
            success = true;
            return block;
        } finally {
            if (success == false) {
                Releasables.close(vector);
                blockFactory.adjustBreaker(-sub.bytesReserved);
            }
        }
    }

    void writeArrayBlock(StreamOutput out) throws IOException {
        writeSubFields(out);
        vector.writeArrayVector(vector.getPositionCount(), out);
    }

    @Override
    public IntVector asVector() {
        return null;
    }

    @Override
    public int valueMaxByteSize() {
        return vector.valueMaxByteSize();
    }

    @Override
    public int getInt(int valueIndex) {
        // Code that reads null elements checks isNullElement first; reaching here on one is an untaught reader.
        assert isNullElement(valueIndex) == false : "read the placeholder of a null element at slot " + valueIndex;
        return vector.getInt(valueIndex);
    }

    @Override
    public IntBlock filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        if (elementNulls != null) {
            return filterKeepingNullElements(positions, offset, length);
        }
        try (var builder = blockFactory().newIntBlockBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                int pos = positions[i];
                if (isNull(pos)) {
                    builder.appendNull();
                    continue;
                }
                int valueCount = getValueCount(pos);
                int first = getFirstValueIndex(pos);
                if (valueCount == 1) {
                    builder.appendInt(getInt(first));
                } else {
                    builder.beginPositionEntry();
                    for (int c = 0; c < valueCount; c++) {
                        builder.appendInt(getInt(first + c));
                    }
                    builder.endPositionEntry();
                }
            }
            return builder.mvOrdering(mvOrdering()).build();
        }
    }

    @Override
    public IntBlock keepMask(BooleanVector mask) {
        if (getPositionCount() == 0) {
            incRef();
            return this;
        }
        if (mask.isConstant()) {
            if (mask.getBoolean(0)) {
                incRef();
                return this;
            }
            return (IntBlock) blockFactory().newConstantNullBlock(getPositionCount());
        }
        if (elementNulls != null) {
            return keepMaskKeepingNullElements(mask);
        }
        try (IntBlock.Builder builder = blockFactory().newIntBlockBuilder(getPositionCount())) {
            // TODO if X-ArrayBlock used BooleanVector for it's null mask then we could shuffle references here.
            for (int p = 0; p < getPositionCount(); p++) {
                if (false == mask.getBoolean(p) || isNull(p)) {
                    builder.appendNull();
                    continue;
                }
                int valueCount = getValueCount(p);
                int start = getFirstValueIndex(p);
                if (valueCount == 1) {
                    builder.appendInt(getInt(start));
                    continue;
                }
                int end = start + valueCount;
                builder.beginPositionEntry();
                for (int i = start; i < end; i++) {
                    builder.appendInt(getInt(i));
                }
                builder.endPositionEntry();
            }
            return builder.build();
        }
    }

    @Override
    public ReleasableIterator<IntBlock> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        return new IntLookup(this, positions, targetBlockSize);
    }

    @Override
    public ElementType elementType() {
        return ElementType.INT;
    }

    @Override
    public IntBlock expand() {
        if (firstValueIndexes == null) {
            incRef();
            return this;
        }
        if (nullsMask == null && elementNulls == null) {
            vector.incRef();
            return vector.asBlock();
        }

        // The following line is correct because positions with multi-values are never null.
        int expandedPositionCount = vector.getPositionCount();
        long bitSetRamUsedEstimate = Math.max(
            Math.max(nullsMask == null ? 0 : nullsMask.size(), elementNulls == null ? 0 : elementNulls.size()),
            BlockRamUsageEstimator.sizeOfBitSet(expandedPositionCount)
        );
        blockFactory().adjustBreaker(bitSetRamUsedEstimate);

        boolean success = false;
        try {
            IntArrayBlock expanded = new IntArrayBlock(
                vector,
                expandedPositionCount,
                null,
                expandedNulls(),
                null,
                MvOrdering.DEDUPLICATED_AND_SORTED_ASCENDING
            );
            blockFactory().adjustBreaker(expanded.ramBytesUsedOnlyBlock() - bitSetRamUsedEstimate);
            // We need to incRef after adjusting any breakers, otherwise we might leak the vector if the breaker trips.
            vector.incRef();
            success = true;
            return expanded;
        } finally {
            if (success == false) {
                blockFactory().adjustBreaker(-bitSetRamUsedEstimate);
            }
        }
    }

    private long ramBytesUsedOnlyBlock() {
        return BASE_RAM_BYTES_USED + BlockRamUsageEstimator.sizeOf(firstValueIndexes) + BlockRamUsageEstimator.sizeOfBitSet(nullsMask)
            + BlockRamUsageEstimator.sizeOfBitSet(elementNulls);
    }

    private IntBlock filterKeepingNullElements(int[] positions, int offset, int length) {
        try (var builder = blockFactory().newIntBlockBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                builder.copyFrom(this, positions[i]);
            }
            return builder.build();
        }
    }

    private IntBlock keepMaskKeepingNullElements(BooleanVector mask) {
        try (var builder = blockFactory().newIntBlockBuilder(getPositionCount())) {
            for (int p = 0; p < getPositionCount(); p++) {
                if (mask.getBoolean(p)) {
                    builder.copyFrom(this, p);
                } else {
                    builder.appendNull();
                }
            }
            return builder.build();
        }
    }

    @Override
    public IntBlock withoutNullElements() {
        if (elementNulls == null) {
            incRef();
            return this;
        }
        return IntBlock.withoutNullElements(this);
    }

    @Override
    public long ramBytesUsed() {
        return ramBytesUsedOnlyBlock() + vector.ramBytesUsed();
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof IntBlock that) {
            return IntBlock.equals(this, that);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return IntBlock.hash(this);
    }

    @Override
    public String toString() {
        return getClass().getSimpleName()
            + "[positions="
            + getPositionCount()
            + ", mvOrdering="
            + mvOrdering()
            + (elementNulls == null ? "" : ", nullElements=" + elementNulls.cardinality())
            + ", vector="
            + vector
            + ']';
    }

    @Override
    public void allowPassingToDifferentDriver() {
        makeRefCountsThreadSafe();
        vector.allowPassingToDifferentDriver();
    }

    @Override
    public void enablePooling() {
        vector.enablePooling();
    }

    @Override
    public BlockFactory blockFactory() {
        return vector.blockFactory();
    }

    @Override
    public void closeInternal() {
        blockFactory().adjustBreaker(-ramBytesUsedOnlyBlock());
        Releasables.closeExpectNoException(vector);
    }
}
