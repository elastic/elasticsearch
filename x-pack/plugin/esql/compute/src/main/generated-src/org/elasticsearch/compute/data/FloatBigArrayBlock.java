/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.FloatArray;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.BitSet;

/**
 * Block implementation that stores values in a {@link FloatBigArrayVector}. Does not take ownership of the given
 * {@link FloatArray} and does not adjust circuit breakers to account for it.
 * This class is generated. Edit {@code X-BigArrayBlock.java.st} instead.
 */
public final class FloatBigArrayBlock extends AbstractArrayBlock implements FloatBlock {

    private static final long BASE_RAM_BYTES_USED = 0; // TODO: fix this
    private final FloatBigArrayVector vector;

    public FloatBigArrayBlock(
        FloatArray values,
        int positionCount,
        int[] firstValueIndexes,
        BitSet nulls,
        MvOrdering mvOrdering,
        BlockFactory blockFactory
    ) {
        this(values, positionCount, firstValueIndexes, nulls, null, mvOrdering, blockFactory);
    }

    public FloatBigArrayBlock(
        FloatArray values,
        int positionCount,
        int[] firstValueIndexes,
        BitSet nulls,
        BitSet elementNulls,
        MvOrdering mvOrdering,
        BlockFactory blockFactory
    ) {
        this(
            new FloatBigArrayVector(values, firstValueIndexes == null ? positionCount : firstValueIndexes[positionCount], blockFactory),
            positionCount,
            firstValueIndexes,
            nulls,
            elementNulls,
            mvOrdering
        );
    }

    private FloatBigArrayBlock(
        FloatBigArrayVector vector, // stylecheck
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

    static FloatBigArrayBlock readArrayBlock(BlockFactory blockFactory, BlockStreamInput in) throws IOException {
        final SubFields sub = new SubFields(blockFactory, in);
        FloatBigArrayVector vector = null;
        boolean success = false;
        try {
            vector = FloatBigArrayVector.readArrayVector(sub.vectorPositions(), in, blockFactory);
            var block = new FloatBigArrayBlock(vector, sub.positionCount, sub.firstValueIndexes, sub.nullsMask, null, sub.mvOrdering);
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
    public FloatVector asVector() {
        return null;
    }

    @Override
    public int valueMaxByteSize() {
        return vector.valueMaxByteSize();
    }

    @Override
    public float getFloat(int valueIndex) {
        // Code that reads null elements checks isNullElement first; reaching here on one is an untaught reader.
        assert isNullElement(valueIndex) == false : "read the placeholder of a null element at slot " + valueIndex;
        return vector.getFloat(valueIndex);
    }

    @Override
    public FloatBlock filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        if (elementNulls != null) {
            return filterKeepingNullElements(positions, offset, length);
        }
        try (var builder = blockFactory().newFloatBlockBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                int pos = positions[i];
                if (isNull(pos)) {
                    builder.appendNull();
                    continue;
                }
                int valueCount = getValueCount(pos);
                int first = getFirstValueIndex(pos);
                if (valueCount == 1) {
                    builder.appendFloat(getFloat(getFirstValueIndex(pos)));
                } else {
                    builder.beginPositionEntry();
                    for (int c = 0; c < valueCount; c++) {
                        builder.appendFloat(getFloat(first + c));
                    }
                    builder.endPositionEntry();
                }
            }
            return builder.mvOrdering(mvOrdering()).build();
        }
    }

    @Override
    public FloatBlock keepMask(BooleanVector mask) {
        if (getPositionCount() == 0) {
            incRef();
            return this;
        }
        if (mask.isConstant()) {
            if (mask.getBoolean(0)) {
                incRef();
                return this;
            }
            return (FloatBlock) blockFactory().newConstantNullBlock(getPositionCount());
        }
        if (elementNulls != null) {
            return keepMaskKeepingNullElements(mask);
        }
        try (FloatBlock.Builder builder = blockFactory().newFloatBlockBuilder(getPositionCount())) {
            // TODO if X-ArrayBlock used BooleanVector for it's null mask then we could shuffle references here.
            for (int p = 0; p < getPositionCount(); p++) {
                if (false == mask.getBoolean(p) || isNull(p)) {
                    builder.appendNull();
                    continue;
                }
                int valueCount = getValueCount(p);
                int start = getFirstValueIndex(p);
                if (valueCount == 1) {
                    builder.appendFloat(getFloat(start));
                    continue;
                }
                int end = start + valueCount;
                builder.beginPositionEntry();
                for (int i = start; i < end; i++) {
                    builder.appendFloat(getFloat(i));
                }
                builder.endPositionEntry();
            }
            return builder.build();
        }
    }

    @Override
    public ReleasableIterator<FloatBlock> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        return new FloatLookup(this, positions, targetBlockSize);
    }

    @Override
    public ElementType elementType() {
        return ElementType.FLOAT;
    }

    @Override
    public FloatBlock expand() {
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
            FloatBigArrayBlock expanded = new FloatBigArrayBlock(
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

    private FloatBlock filterKeepingNullElements(int[] positions, int offset, int length) {
        try (var builder = blockFactory().newFloatBlockBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                builder.copyFrom(this, positions[i]);
            }
            return builder.build();
        }
    }

    private FloatBlock keepMaskKeepingNullElements(BooleanVector mask) {
        try (var builder = blockFactory().newFloatBlockBuilder(getPositionCount())) {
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
    public FloatBlock withoutNullElements() {
        if (elementNulls == null) {
            incRef();
            return this;
        }
        return FloatBlock.withoutNullElements(this);
    }

    @Override
    public long ramBytesUsed() {
        return ramBytesUsedOnlyBlock() + RamUsageEstimator.sizeOf(vector);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof FloatBlock that) {
            return FloatBlock.equals(this, that);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return FloatBlock.hash(this);
    }

    @Override
    public String toString() {
        return getClass().getSimpleName()
            + "[positions="
            + getPositionCount()
            + ", mvOrdering="
            + mvOrdering()
            + (elementNulls == null ? "" : ", nullElements=" + elementNulls.cardinality())
            + ", ramBytesUsed="
            + vector.ramBytesUsed()
            + ']';
    }

    @Override
    public void allowPassingToDifferentDriver() {
        makeRefCountsThreadSafe();
        vector.allowPassingToDifferentDriver();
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
