/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.PagedBytesCursor;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.io.IOException;

/**
 * A {@link BytesRefBlock} consists of a pair: an {@link IntBlock} for ordinals and a {@link BytesRefVector} for the dictionary.
 * Compared to the regular {@link BytesRefBlock}, this block is slower due to indirect access and consume more memory because of
 * the additional ordinals block. However, they offer significant speed improvements and reduced memory usage when byte values are
 * frequently repeated
 */
public final class OrdinalBytesRefBlock extends AbstractBlockRefCounted implements BytesRefBlock {
    private final IntBlock ordinals;
    private final BytesRefVector bytes;
    /** See {@link OrdinalBytesRefVector#isRetained()}. */
    private boolean retained;

    public OrdinalBytesRefBlock retain() {
        this.retained = true;
        return this;
    }

    public boolean isRetained() {
        return retained;
    }

    /** Whether operators should keep this dictionary rather than copy its values out: retained, or large entries. */
    public static boolean keepDictionary(OrdinalBytesRefVector vector) {
        return vector.isRetained() || hasLargeEntries(vector.getDictionaryVector());
    }

    public OrdinalBytesRefBlock(IntBlock ordinals, BytesRefVector bytes) {
        this.ordinals = ordinals;
        this.bytes = bytes;
    }

    static OrdinalBytesRefBlock readOrdinalBlock(BlockFactory blockFactory, BlockStreamInput in) throws IOException {
        BytesRefVector bytes = null;
        OrdinalBytesRefBlock result = null;
        IntBlock ordinals = IntBlock.readFrom(in);
        try {
            bytes = BytesRefVector.readFrom(blockFactory, in);
            result = new OrdinalBytesRefBlock(ordinals, bytes);
        } finally {
            if (result == null) {
                Releasables.close(ordinals, bytes);
            }
        }
        return result;
    }

    void writeOrdinalBlock(StreamOutput out) throws IOException {
        ordinals.writeTo(out);
        bytes.writeTo(out);
    }

    /**
     * Returns true if this ordinal block is dense enough to enable optimizations using its ordinals
     */
    public boolean isDense() {
        return isDense(ordinals.getTotalValueCount(), bytes.getPositionCount());
    }

    /**
     * Entries at least this large on average are worth keeping dictionary encoded through operators that would copy them out
     * to the rows, such as label containers and packed keys. Smaller ones are cheaper to copy than to carry ordinals for.
     */
    public static final int LARGE_ENTRY_BYTES = 64;

    /** Whether the entries of {@code dictionary} are large on average, see {@link #LARGE_ENTRY_BYTES}. */
    public static boolean hasLargeEntries(BytesRefVector dictionary) {
        int entries = dictionary.getPositionCount();
        return entries > 0 && dictionary.estimateTotalValueBytes() / entries >= LARGE_ENTRY_BYTES;
    }

    public static boolean isDense(long totalPositions, long dictionarySize) {
        return totalPositions >= 10 && totalPositions >= dictionarySize * 2L;
    }

    public IntBlock getOrdinalsBlock() {
        return ordinals;
    }

    public BytesRefVector getDictionaryVector() {
        return bytes;
    }

    @Override
    public BytesRef getBytesRef(int valueIndex, BytesRef dest) {
        return bytes.getBytesRef(ordinals.getInt(valueIndex), dest);
    }

    @Override
    public PagedBytesCursor get(int valueIndex, PagedBytesCursor scratch) {
        return bytes.get(ordinals.getInt(valueIndex), scratch);
    }

    @Override
    public OrdinalBytesRefVector asVector() {
        IntVector vector = ordinals.asVector();
        if (vector != null) {
            OrdinalBytesRefVector v = new OrdinalBytesRefVector(vector, bytes);
            return retained ? v.retain() : v;
        } else {
            return null;
        }
    }

    @Override
    public OrdinalBytesRefBlock asOrdinals() {
        return this;
    }

    @Override
    public long estimateTotalValueBytes() {
        // Each value counts as the dictionary's average term, so the ordinals are never read.
        final int terms = bytes.getPositionCount();
        return terms == 0 ? 0 : bytes.estimateTotalValueBytes() * ordinals.getTotalValueCount() / terms;
    }

    @Override
    public BytesRefBlock slice(int beginInclusive, int endExclusive) {
        if (beginInclusive == 0 && endExclusive == getPositionCount()) {
            incRef();
            return this;
        }
        IntBlock slicedOrdinals = ordinals.slice(beginInclusive, endExclusive);
        bytes.incRef();
        OrdinalBytesRefBlock sliced = new OrdinalBytesRefBlock(slicedOrdinals, bytes);
        return retained ? sliced.retain() : sliced;
    }

    @Override
    public BytesRefBlock filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        // Do not build a filtered block using the same dictionary, because dictionary entries that are not referenced
        // may reappear when hashing the dictionary in BlockHash.
        // TODO: merge this BytesRefArrayBlock#filter
        final OrdinalBytesRefVector vector = asVector();
        if (vector != null) {
            return vector.filter(mayContainDuplicates, positions, offset, length).asBlock();
        }
        BytesRef scratch = new BytesRef();
        try (BytesRefBlock.Builder builder = blockFactory().newBytesRefBlockBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                int pos = positions[i];
                if (isNull(pos)) {
                    builder.appendNull();
                    continue;
                }
                int valueCount = getValueCount(pos);
                int first = getFirstValueIndex(pos);
                if (valueCount == 1) {
                    builder.appendBytesRef(getBytesRef(getFirstValueIndex(pos), scratch));
                } else {
                    builder.beginPositionEntry();
                    for (int c = 0; c < valueCount; c++) {
                        builder.appendBytesRef(getBytesRef(first + c, scratch));
                    }
                    builder.endPositionEntry();
                }
            }
            return builder.mvOrdering(mvOrdering()).build();
        }
    }

    @Override
    public BytesRefBlock keepMask(BooleanVector mask) {
        if (getPositionCount() == 0) {
            incRef();
            return this;
        }
        if (mask.isConstant()) {
            if (mask.getBoolean(0)) {
                incRef();
                return this;
            }
            return (BytesRefBlock) blockFactory().newConstantNullBlock(getPositionCount());
        }
        OrdinalBytesRefBlock result = null;
        IntBlock filteredOrdinals = ordinals.keepMask(mask);
        try {
            result = new OrdinalBytesRefBlock(filteredOrdinals, bytes);
            if (retained) {
                result.retain();
            }
            bytes.incRef();
        } finally {
            if (result == null) {
                filteredOrdinals.close();
            }
        }
        return result;
    }

    @Override
    public ReleasableIterator<BytesRefBlock> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        return new BytesRefLookup(this, positions, targetBlockSize);
    }

    @Override
    public OrdinalBytesRefBlock deepCopy(BlockFactory blockFactory) {
        IntBlock copiedOrdinals = null;
        BytesRefVector copiedBytes = null;
        try {
            copiedOrdinals = ordinals.deepCopy(blockFactory);
            copiedBytes = bytes.deepCopy(blockFactory);
            OrdinalBytesRefBlock result = new OrdinalBytesRefBlock(copiedOrdinals, copiedBytes);
            copiedOrdinals = null;
            copiedBytes = null;
            return result;
        } finally {
            Releasables.closeExpectNoException(copiedOrdinals, copiedBytes);
        }
    }

    @Override
    protected void closeInternal() {
        Releasables.close(ordinals, bytes);
    }

    @Override
    public int getTotalValueCount() {
        return ordinals.getTotalValueCount();
    }

    @Override
    public int getPositionCount() {
        return ordinals.getPositionCount();
    }

    @Override
    public int getFirstValueIndex(int position) {
        return ordinals.getFirstValueIndex(position);
    }

    @Override
    public int getValueCount(int position) {
        return ordinals.getValueCount(position);
    }

    @Override
    public ElementType elementType() {
        return bytes.elementType();
    }

    @Override
    public int valueMaxByteSize() {
        return bytes.valueMaxByteSize();
    }

    @Override
    public BlockFactory blockFactory() {
        return ordinals.blockFactory();
    }

    @Override
    public void allowPassingToDifferentDriver() {
        makeRefCountsThreadSafe();
        ordinals.allowPassingToDifferentDriver();
        bytes.allowPassingToDifferentDriver();
    }

    @Override
    public boolean isNull(int position) {
        return ordinals.isNull(position);
    }

    @Override
    public boolean mayHaveNulls() {
        return ordinals.mayHaveNulls();
    }

    @Override
    public boolean areAllValuesNull() {
        return ordinals.areAllValuesNull();
    }

    @Override
    public int nullValuesCount() {
        return ordinals.nullValuesCount();
    }

    @Override
    public boolean mayHaveMultivaluedFields() {
        return ordinals.mayHaveMultivaluedFields();
    }

    @Override
    public boolean doesHaveMultivaluedFields() {
        return ordinals.doesHaveMultivaluedFields();
    }

    @Override
    public MvOrdering mvOrdering() {
        return ordinals.mvOrdering();
    }

    @Override
    public OrdinalBytesRefBlock expand() {
        if (mayHaveMultivaluedFields() == false) {
            incRef();
            return this;
        }
        OrdinalBytesRefBlock result = null;
        IntBlock expandedOrdinals = ordinals.expand();
        try {
            result = new OrdinalBytesRefBlock(expandedOrdinals, bytes);
            bytes.incRef();
        } finally {
            if (result == null) {
                expandedOrdinals.close();
            }
        }
        return result;
    }

    @Override
    public long ramBytesUsed() {
        return ordinals.ramBytesUsed() + bytes.ramBytesUsed();
    }

    @Override
    public boolean equals(Object o) {
        if (o instanceof BytesRefBlock b) {
            return BytesRefBlock.equals(this, b);
        } else {
            return false;
        }
    }

    @Override
    public int hashCode() {
        return BytesRefBlock.hash(this);
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "[positions=" + getPositionCount() + ", ordinals=" + ordinals + ", bytes=" + bytes + "]";
    }
}
