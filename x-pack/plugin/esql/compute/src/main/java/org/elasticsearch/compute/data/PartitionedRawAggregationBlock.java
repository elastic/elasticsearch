/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.io.IOException;

/**
 * Carries raw partitioned fixed-width keys and aggregate-input columns from an {@code INITIAL} operator
 * directly to a {@code FINAL} {@link org.elasticsearch.compute.operator.ParallelHashAggregationOperator}
 * on the same node.
 * <p>
 * Not serializable; never crosses the wire.
 */
public final class PartitionedRawAggregationBlock implements Block {
    private BlockFactory blockFactory;
    private final int totalRows;
    private RawPartitionedBuffer.PartitionedRawData data;
    private final AbstractRefCounted refs;
    private Releasable attachedReleasable = null;

    @SuppressWarnings("this-escape")
    public PartitionedRawAggregationBlock(BlockFactory blockFactory, RawPartitionedBuffer.PartitionedRawData data) {
        this.blockFactory = blockFactory;
        this.totalRows = data.totalRows();
        this.data = data;
        this.refs = AbstractRefCounted.of(() -> {
            var current = this.data;
            if (current != null) {
                this.data = null;
                current.releaseAll(this.blockFactory.breaker());
            }
            Releasables.close(attachedReleasable);
        });
    }

    /**
     * Moves the partitioned raw data out of this block; the caller owns releasing it.
     */
    public RawPartitionedBuffer.PartitionedRawData takeData() {
        var result = data;
        data = null;
        return result;
    }

    @Override
    public Vector asVector() {
        return null;
    }

    @Override
    public int getPositionCount() {
        return totalRows;
    }

    @Override
    public int getFirstValueIndex(int position) {
        return position;
    }

    @Override
    public int getValueCount(int position) {
        return 1;
    }

    @Override
    public int getTotalValueCount() {
        return totalRows;
    }

    @Override
    public ElementType elementType() {
        return ElementType.UNKNOWN;
    }

    @Override
    public int valueMaxByteSize() {
        return 0;
    }

    @Override
    public BlockFactory blockFactory() {
        return blockFactory;
    }

    @Override
    public void allowPassingToDifferentDriver() {
        blockFactory = blockFactory.parent();
    }

    @Override
    public boolean isReleased() {
        return refs.hasReferences() == false;
    }

    @Override
    public void attachReleasable(Releasable releasable) {
        this.attachedReleasable = attachedReleasable == null ? releasable : Releasables.wrap(attachedReleasable, releasable);
    }

    @Override
    public boolean isNull(int position) {
        return false;
    }

    @Override
    public boolean mayHaveNulls() {
        return false;
    }

    @Override
    public boolean areAllValuesNull() {
        return false;
    }

    @Override
    public int nullValuesCount() {
        return 0;
    }

    @Override
    public boolean mayHaveMultivaluedFields() {
        return false;
    }

    @Override
    public boolean doesHaveMultivaluedFields() {
        return false;
    }

    @Override
    public Block filter(boolean mayContainDuplicates, int[] positions, int offset, int length) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Block keepMask(BooleanVector mask) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ReleasableIterator<? extends Block> lookup(IntBlock positions, ByteSizeValue targetBlockSize) {
        throw new UnsupportedOperationException();
    }

    @Override
    public MvOrdering mvOrdering() {
        return MvOrdering.UNORDERED;
    }

    @Override
    public Block slice(int beginInclusive, int endExclusive) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Block expand() {
        throw new UnsupportedOperationException();
    }

    @Override
    public Block deepCopy(BlockFactory blockFactory) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("PartitionedRawAggregationBlock does not support serialization");
    }

    @Override
    public long ramBytesUsed() {
        return data != null ? data.reservedBytes.get() : 0L;
    }

    @Override
    public void incRef() {
        refs.incRef();
    }

    @Override
    public boolean tryIncRef() {
        return refs.tryIncRef();
    }

    @Override
    public boolean decRef() {
        return refs.decRef();
    }

    @Override
    public boolean hasReferences() {
        return refs.hasReferences();
    }

    @Override
    public void close() {
        refs.decRef();
    }

    @Override
    public String toString() {
        return "PartitionedRawAggregationBlock{rows=" + totalRows + "}";
    }
}
