/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.PagedBytesCursor;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.io.IOException;

/**
 * A {@link BytesRefVector} consists of a pair: an {@link IntVector} for ordinals and a {@link BytesRefVector} for the dictionary.
 * Compared to the regular {@link BytesRefVector}, this block is slower due to indirect access and consume more memory because of
 * the additional ordinals vector. However, they offer significant speed improvements and reduced memory usage when byte values are
 * frequently repeated
 */
public final class OrdinalBytesRefVector extends AbstractBlockRefCounted implements BytesRefVector {
    private final IntVector ordinals;
    private final BytesRefVector bytes;
    /**
     * Set by producers of label containers and packed keys: operators keep this dictionary however small its entries,
     * because the functions above re-read every value they get flat. In memory only.
     */
    private boolean retained;

    /** Marks the dictionary as one operators must not copy out to the rows, see {@link #isRetained()}. */
    public OrdinalBytesRefVector retain() {
        this.retained = true;
        return this;
    }

    public boolean isRetained() {
        return retained;
    }

    public OrdinalBytesRefVector(IntVector ordinals, BytesRefVector bytes) {
        this.ordinals = ordinals;
        this.bytes = bytes;
    }

    static OrdinalBytesRefVector readOrdinalVector(BlockFactory blockFactory, StreamInput in) throws IOException {
        IntVector ordinals = IntVector.readFrom(blockFactory, in);
        BytesRefVector bytes = null;
        OrdinalBytesRefVector result = null;
        try {
            bytes = BytesRefVector.readFrom(blockFactory, in);
            result = new OrdinalBytesRefVector(ordinals, bytes);
        } finally {
            if (result == null) {
                Releasables.close(ordinals, bytes);
            }
        }
        return result;
    }

    void writeOrdinalVector(StreamOutput out) throws IOException {
        ordinals.writeTo(out);
        bytes.writeTo(out);
    }

    /**
     * Returns true if this ordinal vector is dense enough to enable optimizations using its ordinals
     */
    public boolean isDense() {
        return OrdinalBytesRefBlock.isDense(ordinals.getPositionCount(), bytes.getPositionCount());
    }

    @Override
    public int getPositionCount() {
        return ordinals.getPositionCount();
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
    public BytesRef getBytesRef(int position, BytesRef dest) {
        return bytes.getBytesRef(ordinals.getInt(position), dest);
    }

    @Override
    public PagedBytesCursor get(int position, PagedBytesCursor scratch) {
        return bytes.get(ordinals.getInt(position), scratch);
    }

    @Override
    public OrdinalBytesRefBlock asBlock() {
        OrdinalBytesRefBlock block = new OrdinalBytesRefBlock(ordinals.asBlock(), bytes);
        return retained ? block.retain() : block;
    }

    @Override
    public OrdinalBytesRefVector asOrdinals() {
        return this;
    }

    @Override
    public long estimateTotalValueBytes() {
        // Each value counts as the dictionary's average term, so the ordinals are never read.
        final int terms = bytes.getPositionCount();
        return terms == 0 ? 0 : bytes.estimateTotalValueBytes() * getPositionCount() / terms;
    }

    public IntVector getOrdinalsVector() {
        return ordinals;
    }

    public BytesRefVector getDictionaryVector() {
        return bytes;
    }

    @Override
    public BytesRefVector filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        // Do not build a filtered block using the same dictionary, because dictionary entries that are not referenced
        // may reappear when hashing the dictionary in BlockHash.
        final BytesRef scratch = new BytesRef();
        try (BytesRefVector.Builder builder = blockFactory().newBytesRefVectorBuilder(length)) {
            for (int i = offset, end = offset + length; i < end; i++) {
                builder.appendBytesRef(getBytesRef(positions[i], scratch));
            }
            return builder.build();
        }
    }

    @Override
    public BytesRefBlock keepMask(BooleanVector mask) {
        /*
         * The implementation in OrdinalBytesRefBlock is quite fast and
         * amounts to the same thing so we can just reuse it.
         */
        return asBlock().keepMask(mask);
    }

    @Override
    public BytesRefVector slice(int beginInclusive, int endExclusive) {
        if (beginInclusive == 0 && endExclusive == getPositionCount()) {
            incRef();
            return this;
        }
        IntVector slicedOrdinals = ordinals.slice(beginInclusive, endExclusive);
        bytes.incRef();
        OrdinalBytesRefVector sliced = new OrdinalBytesRefVector(slicedOrdinals, bytes);
        return retained ? sliced.retain() : sliced;
    }

    @Override
    public OrdinalBytesRefVector deepCopy(BlockFactory blockFactory) {
        IntVector copiedOrdinals = null;
        BytesRefVector copiedBytes = null;
        try {
            copiedOrdinals = ordinals.deepCopy(blockFactory);
            copiedBytes = bytes.deepCopy(blockFactory);
            OrdinalBytesRefVector result = new OrdinalBytesRefVector(copiedOrdinals, copiedBytes);
            copiedOrdinals = null;
            copiedBytes = null;
            return result;
        } finally {
            Releasables.closeExpectNoException(copiedOrdinals, copiedBytes);
        }
    }

    @Override
    public ReleasableIterator<? extends BytesRefBlock> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        return new BytesRefLookup(asBlock(), positions, targetBlockSize);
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
    public boolean isConstant() {
        return bytes.isConstant() || ordinals.isConstant();
    }

    @Override
    public long ramBytesUsed() {
        return ordinals.ramBytesUsed() + bytes.ramBytesUsed();
    }

    @Override
    protected void closeInternal() {
        Releasables.close(ordinals, bytes);
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "[positions=" + getPositionCount() + ", ordinals=" + ordinals + ", bytes=" + bytes + "]";
    }

    @Override
    public boolean equals(Object o) {
        if (o instanceof BytesRefVector other) {
            return BytesRefVector.equals(this, other);
        } else {
            return false;
        }
    }

    @Override
    public int hashCode() {
        return BytesRefVector.hash(this);
    }
}
