/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;

import java.io.IOException;
import java.util.BitSet;

abstract class AbstractArrayBlock extends AbstractBlockRefCounted implements Block {
    private final MvOrdering mvOrdering;
    protected final int positionCount;

    @Nullable
    protected final int[] firstValueIndexes;

    @Nullable
    protected final BitSet nullsMask;

    /**
     * The {@code null} elements of multivalued positions, indexed by value slot rather than by position.
     * {@code null} when the block has none, which is every block not built with
     * {@link Block.Builder#appendNullElement()}.
     */
    @Nullable
    protected final BitSet elementNulls;

    /**
     * @param positionCount the number of values in this block
     */
    protected AbstractArrayBlock(int positionCount, @Nullable int[] firstValueIndexes, @Nullable BitSet nullsMask, MvOrdering mvOrdering) {
        this(positionCount, firstValueIndexes, nullsMask, null, mvOrdering);
    }

    /**
     * @param positionCount the number of values in this block
     * @param elementNulls the {@code null} elements by value slot, or {@code null} for none
     */
    protected AbstractArrayBlock(
        int positionCount,
        @Nullable int[] firstValueIndexes,
        @Nullable BitSet nullsMask,
        @Nullable BitSet elementNulls,
        MvOrdering mvOrdering
    ) {
        this.positionCount = positionCount;
        this.firstValueIndexes = firstValueIndexes;
        this.elementNulls = elementNulls == null || elementNulls.isEmpty() ? null : elementNulls;
        // A null element makes every ordering claim false: the shortcuts behind them read slots without looking at elementNulls.
        this.mvOrdering = this.elementNulls == null ? mvOrdering : MvOrdering.UNORDERED;
        this.nullsMask = nullsMask == null || nullsMask.isEmpty() ? null : nullsMask;
        assert nullsMask != null || firstValueIndexes != null : "Create VectorBlock instead";
        assert this.elementNulls == null || firstValueIndexes != null : "null elements require firstValueIndexes";
        assert assertInvariants();
    }

    @Override
    public final boolean mayHaveMultivaluedFields() {
        /*
         * This could return a false positive if all the indices are one away from
         * each other. But we will try to avoid that.
         */
        return firstValueIndexes != null;
    }

    @Override
    public boolean doesHaveMultivaluedFields() {
        if (false == mayHaveMultivaluedFields()) {
            return false;
        }
        for (int p = 0; p < getPositionCount(); p++) {
            if (getValueCount(p) > 1) {
                return true;
            }
        }
        return false;
    }

    @Override
    public final MvOrdering mvOrdering() {
        return mvOrdering;
    }

    protected final BitSet shiftNullsToExpandedPositions() {
        BitSet expanded = new BitSet(nullsMask.size());
        int next = -1;
        while ((next = nullsMask.nextSetBit(next + 1)) != -1) {
            expanded.set(getFirstValueIndex(next));
        }
        return expanded;
    }

    /**
     * The null mask of {@link #expand()}: every slot becomes a position, so a null position's mask bit moves to its
     * one slot, and a {@code null} element, already indexed by slot, becomes a {@code null} position as it is.
     */
    protected final BitSet expandedNulls() {
        if (nullsMask == null) {
            return (BitSet) elementNulls.clone();
        }
        BitSet expanded = shiftNullsToExpandedPositions();
        if (elementNulls != null) {
            expanded.or(elementNulls);
        }
        return expanded;
    }

    private boolean assertInvariants() {
        if (firstValueIndexes != null) {
            assert firstValueIndexes.length >= getPositionCount() + 1 : firstValueIndexes.length + " < " + positionCount;
            for (int i = 0; i < getPositionCount(); i++) {
                assert firstValueIndexes[i + 1] > firstValueIndexes[i] : firstValueIndexes[i + 1] + " <= " + firstValueIndexes[i];
            }
        }
        if (nullsMask != null) {
            assert nullsMask.nextSetBit(getPositionCount() + 1) == -1;
        }
        if (firstValueIndexes != null && nullsMask != null) {
            for (int i = 0; i < getPositionCount(); i++) {
                // Either we have multi-values or a null but never both.
                assert ((nullsMask.get(i) == false) || (firstValueIndexes[i + 1] - firstValueIndexes[i]) == 1);
            }
        }
        if (elementNulls != null) {
            int slots = firstValueIndexes[getPositionCount()];
            assert elementNulls.nextSetBit(slots) == -1 : "null element past the last slot " + slots;
            if (nullsMask != null) {
                for (int p = nullsMask.nextSetBit(0); p >= 0 && p < getPositionCount(); p = nullsMask.nextSetBit(p + 1)) {
                    assert elementNulls.get(firstValueIndexes[p]) == false : "null element on the slot of null position " + p;
                }
            }
        }
        return true;
    }

    @Override
    public final boolean mayHaveNullElements() {
        return elementNulls != null;
    }

    @Override
    public final boolean isNullElement(int valueIndex) {
        return elementNulls != null && elementNulls.get(valueIndex);
    }

    @Override
    public final boolean isNullOrLoneNullElement(int position) {
        if (isNull(position)) {
            return true;
        }
        return elementNulls != null && getValueCount(position) == 1 && elementNulls.get(firstValueIndexes[position]);
    }

    @Override
    public final int nullElementCount(int position) {
        if (elementNulls == null || isNull(position)) {
            return 0;
        }
        int first = firstValueIndexes[position];
        int end = firstValueIndexes[position + 1];
        int count = 0;
        for (int i = elementNulls.nextSetBit(first); i >= 0 && i < end; i = elementNulls.nextSetBit(i + 1)) {
            count++;
        }
        return count;
    }

    @Override
    public final int getTotalValueCount() {
        if (firstValueIndexes == null) {
            return positionCount - nullValuesCount();
        }
        int nullElements = elementNulls == null ? 0 : elementNulls.cardinality();
        return firstValueIndexes[positionCount] - nullValuesCount() - nullElements;
    }

    @Override
    public final int getPositionCount() {
        return positionCount;
    }

    /** Gets the index of the first value for the given position. */
    public final int getFirstValueIndex(int position) {
        return firstValueIndexes == null ? position : firstValueIndexes[position];
    }

    /** Gets the number of values for the given position, possibly 0. */
    @Override
    public final int getValueCount(int position) {
        return isNull(position) ? 0 : firstValueIndexes == null ? 1 : firstValueIndexes[position + 1] - firstValueIndexes[position];
    }

    @Override
    public final boolean isNull(int position) {
        return mayHaveNulls() && nullsMask.get(position);
    }

    @Override
    public final boolean mayHaveNulls() {
        return nullsMask != null;
    }

    @Override
    public final int nullValuesCount() {
        return mayHaveNulls() ? nullsMask.cardinality() : 0;
    }

    @Override
    public final boolean areAllValuesNull() {
        return nullValuesCount() == getPositionCount();
    }

    static final class SubFields {
        long bytesReserved = 0;
        final int positionCount;
        final int[] firstValueIndexes;
        final BitSet nullsMask;
        final MvOrdering mvOrdering;

        SubFields(BlockFactory blockFactory, StreamInput in) throws IOException {
            this.positionCount = in.readVInt();
            boolean success = false;
            try {
                if (in.readBoolean()) {
                    bytesReserved += blockFactory.preAdjustBreakerForInt(positionCount + 1);
                    final int[] values = new int[positionCount + 1];
                    values[0] = in.readVInt();
                    for (int i = 1; i <= positionCount; i++) {
                        values[i] = values[i - 1] + in.readVInt();
                    }
                    this.firstValueIndexes = values;
                } else {
                    this.firstValueIndexes = null;
                }
                if (in.readBoolean()) {
                    bytesReserved += blockFactory.preAdjustBreakerForLong(positionCount / Long.BYTES);
                    nullsMask = BitSet.valueOf(in.readLongArray());
                } else {
                    nullsMask = null;
                }
                this.mvOrdering = in.readEnum(MvOrdering.class);
                success = true;
            } finally {
                if (success == false) {
                    blockFactory.adjustBreaker(-bytesReserved);
                }
            }
        }

        int vectorPositions() {
            return firstValueIndexes == null ? positionCount : firstValueIndexes[positionCount];
        }
    }

    void writeSubFields(StreamOutput out) throws IOException {
        assert elementNulls == null : "blocks with null elements serialize slot by slot, see SERIALIZE_BLOCK_VALUES_WITH_NULL_ELEMENTS";
        out.writeVInt(positionCount);
        out.writeBoolean(firstValueIndexes != null);
        if (firstValueIndexes != null) {
            // firstValueIndexes are monotonic increasing
            out.writeVInt(firstValueIndexes[0]);
            for (int i = 1; i <= positionCount; i++) {
                out.writeVInt(firstValueIndexes[i] - firstValueIndexes[i - 1]);
            }
        }
        out.writeBoolean(nullsMask != null);
        if (nullsMask != null) {
            out.writeLongArray(nullsMask.toLongArray());
        }
        out.writeEnum(mvOrdering);
    }
}
