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
$endif$
import org.apache.lucene.util.RamUsageEstimator;
$if(BytesRef)$
import org.elasticsearch.common.bytes.PagedBytesCursor;
$endif$
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.BitSet;
// end generated imports

/**
 * Block implementation that stores values in a {@link $Type$ArrayVector}.
$if(BytesRef)$
 * Does not take ownership of the given {@link BytesRefArray} and does not adjust circuit breakers to account for it.
$endif$
 * This class is generated. Edit {@code X-ArrayBlock.java.st} instead.
 */
public final class $Type$ArrayBlock extends AbstractArrayBlock implements $Type$Block {

    static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance($Type$ArrayBlock.class);

    private final $Type$ArrayVector vector;

    $Type$ArrayBlock(
        $if(BytesRef)$BytesRefArray$else$$type$[]$endif$ values,
        int positionCount,
        int[] firstValueIndexes,
        BitSet nulls,
        MvOrdering mvOrdering,
        BlockFactory blockFactory
    ) {
        this(values, positionCount, firstValueIndexes, nulls, null, mvOrdering, blockFactory);
    }

    $Type$ArrayBlock(
        $if(BytesRef)$BytesRefArray$else$$type$[]$endif$ values,
        int positionCount,
        int[] firstValueIndexes,
        BitSet nulls,
        BitSet elementNulls,
        MvOrdering mvOrdering,
        BlockFactory blockFactory
    ) {
        this(
            new $Type$ArrayVector(values, firstValueIndexes == null ? positionCount : firstValueIndexes[positionCount], blockFactory),
            positionCount,
            firstValueIndexes,
            nulls,
            elementNulls,
            mvOrdering
        );
    }

    private $Type$ArrayBlock(
        $Type$ArrayVector vector, // stylecheck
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

    static $Type$ArrayBlock readArrayBlock(BlockFactory blockFactory, BlockStreamInput in) throws IOException {
        final SubFields sub = new SubFields(blockFactory, in);
        $Type$ArrayVector vector = null;
        boolean success = false;
        try {
            vector = $Type$ArrayVector.readArrayVector(sub.vectorPositions(), in, blockFactory);
            var block = new $Type$ArrayBlock(vector, sub.positionCount, sub.firstValueIndexes, sub.nullsMask, null, sub.mvOrdering);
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
    public $Type$Vector asVector() {
        return null;
    }

    @Override
    public int valueMaxByteSize() {
        return vector.valueMaxByteSize();
    }

$if(BytesRef)$
    @Override
    public long estimateTotalValueBytes() {
        return vector.estimateTotalValueBytes();
    }

    @Override
    public OrdinalBytesRefBlock asOrdinals() {
        return null;
    }

$elseif(boolean)$
    @Override
    public ToMask toMask() {
        if (getPositionCount() == 0) {
            return new ToMask(blockFactory().newConstantBooleanVector(false, 0), false);
        }
        try (BooleanVector.FixedBuilder builder = blockFactory().newBooleanVectorFixedBuilder(getPositionCount())) {
            boolean hasMv = false;
            for (int p = 0; p < getPositionCount(); p++) {
                builder.appendBoolean(isNull(p) ? false : switch (getValueCount(p)) {
                    // a lone null element, [null], is null, so not true
                    case 1 -> isNullElement(getFirstValueIndex(p)) == false && getBoolean(getFirstValueIndex(p));
                    default -> {
                        hasMv = true;
                        yield false;
                    }
                });
            }
            return new ToMask(builder.build(), hasMv);
        }
    }
$endif$

    @Override
$if(BytesRef)$
    public BytesRef getBytesRef(int valueIndex, BytesRef dest) {
        // Code that reads null elements checks isNullElement first; reaching here on one is an untaught reader.
        assert isNullElement(valueIndex) == false : "read the placeholder of a null element at slot " + valueIndex;
        return vector.getBytesRef(valueIndex, dest);
$else$
    public $type$ get$Type$(int valueIndex) {
        // Code that reads null elements checks isNullElement first; reaching here on one is an untaught reader.
        assert isNullElement(valueIndex) == false : "read the placeholder of a null element at slot " + valueIndex;
        return vector.get$Type$(valueIndex);
$endif$
    }

$if(BytesRef)$
    @Override
    public PagedBytesCursor get(int valueIndex, PagedBytesCursor scratch) {
        // Code that reads null elements checks isNullElement first; reaching here on one is an untaught reader.
        assert isNullElement(valueIndex) == false : "read the placeholder of a null element at slot " + valueIndex;
        return vector.get(valueIndex, scratch);
    }

$endif$
    @Override
    public $Type$Block filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        if (elementNulls != null) {
            return filterKeepingNullElements(positions, offset, length);
        }
$if(BytesRef)$
        final BytesRef scratch = new BytesRef();
$endif$
        try (var builder = blockFactory().new$Type$BlockBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                int pos = positions[i];
                if (isNull(pos)) {
                    builder.appendNull();
                    continue;
                }
                int valueCount = getValueCount(pos);
                int first = getFirstValueIndex(pos);
                if (valueCount == 1) {
                    builder.append$Type$(get$Type$(first$if(BytesRef)$, scratch$endif$));
                } else {
                    builder.beginPositionEntry();
                    for (int c = 0; c < valueCount; c++) {
                        builder.append$Type$(get$Type$(first + c$if(BytesRef)$, scratch$endif$));
                    }
                    builder.endPositionEntry();
                }
            }
            return builder.mvOrdering(mvOrdering()).build();
        }
    }

    @Override
    public $Type$Block keepMask(BooleanVector mask) {
        if (getPositionCount() == 0) {
            incRef();
            return this;
        }
        if (mask.isConstant()) {
            if (mask.getBoolean(0)) {
                incRef();
                return this;
            }
            return ($Type$Block) blockFactory().newConstantNullBlock(getPositionCount());
        }
        if (elementNulls != null) {
            return keepMaskKeepingNullElements(mask);
        }
$if(BytesRef)$
        BytesRef scratch = new BytesRef();
$endif$
        try ($Type$Block.Builder builder = blockFactory().new$Type$BlockBuilder(getPositionCount())) {
            // TODO if X-ArrayBlock used BooleanVector for it's null mask then we could shuffle references here.
            for (int p = 0; p < getPositionCount(); p++) {
                if (false == mask.getBoolean(p) || isNull(p)) {
                    builder.appendNull();
                    continue;
                }
                int valueCount = getValueCount(p);
                int start = getFirstValueIndex(p);
                if (valueCount == 1) {
                    builder.append$Type$(get$Type$(start$if(BytesRef)$, scratch$endif$));
                    continue;
                }
                int end = start + valueCount;
                builder.beginPositionEntry();
                for (int i = start; i < end; i++) {
                    builder.append$Type$(get$Type$(i$if(BytesRef)$, scratch$endif$));
                }
                builder.endPositionEntry();
            }
            return builder.build();
        }
    }

    @Override
    public ReleasableIterator<$Type$Block> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        return new $Type$Lookup(this, positions, targetBlockSize);
    }

    @Override
    public ElementType elementType() {
        return ElementType.$TYPE$;
    }

    @Override
    public $Type$Block expand() {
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
            $Type$ArrayBlock expanded = new $Type$ArrayBlock(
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

    private $Type$Block filterKeepingNullElements(int[] positions, int offset, int length) {
$if(BytesRef)$
        BytesRef scratch = new BytesRef();
$endif$
        try (var builder = blockFactory().new$Type$BlockBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                builder.copyFrom(this, positions[i]$if(BytesRef)$, scratch$endif$);
            }
            return builder.build();
        }
    }

    private $Type$Block keepMaskKeepingNullElements(BooleanVector mask) {
$if(BytesRef)$
        BytesRef scratch = new BytesRef();
$endif$
        try (var builder = blockFactory().new$Type$BlockBuilder(getPositionCount())) {
            for (int p = 0; p < getPositionCount(); p++) {
                if (mask.getBoolean(p)) {
                    builder.copyFrom(this, p$if(BytesRef)$, scratch$endif$);
                } else {
                    builder.appendNull();
                }
            }
            return builder.build();
        }
    }

    @Override
    public $Type$Block withoutNullElements() {
        if (elementNulls == null) {
            incRef();
            return this;
        }
        return $Type$Block.withoutNullElements(this);
    }

    @Override
    public long ramBytesUsed() {
        return ramBytesUsedOnlyBlock() + vector.ramBytesUsed();
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof $Type$Block that) {
            return $Type$Block.equals(this, that);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return $Type$Block.hash(this);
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

$if(int||long||double)$
    @Override
    public void enablePooling() {
        vector.enablePooling();
    }

$endif$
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
