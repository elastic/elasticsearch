/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.LongHashTable;
import org.elasticsearch.compute.aggregation.blockhash.HashImplFactory;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * Helper for the {@link ValuesIntAggregator}, {@link ValuesFloatAggregator} and {@link ValuesBytesRefAggregator}
 * collecting values after the first in each group are collected in a hash, keyed
 * by the pair of groupId and value.
 */
public class ValuesNextLong implements Releasable {
    private final LongHashTable hashes;

    public ValuesNextLong(BlockFactory blockFactory) {
        this.hashes = HashImplFactory.newLongHash(blockFactory);
    }

    /**
     * Records {@code (groupId, v)} and returns {@code true} if the pair was newly inserted.
     */
    boolean add(int groupId, int v) {
        /*
         * Encode the groupId and value into a single long -
         * the top 32 bits for the group, the bottom 32 for the value.
         */
        return hashes.add((((long) groupId) << Integer.SIZE) | (v & 0xFFFFFFFFL)) >= 0;
    }

    /**
     * Adds {@code length} packed {@code (groupId, v)} keys in bulk, writing raw signed ids into {@code rawIds}.
     */
    void bulkAddRaw(long[] encodedKeys, int[] rawIds, int length) {
        hashes.bulkAddRaw(encodedKeys, rawIds, length);
    }

    /**
     * Records {@code (groupId, v)} using IEEE bit representation and returns {@code true} if the pair was newly inserted.
     */
    boolean add(int groupId, float v) {
        return add(groupId, Float.floatToIntBits(v));
    }

    int getInt(ValuesNextPreparedForEmitting prepared, int index) {
        long both = hashes.get(prepared.ids[index]);
        return (int) (both & 0xFFFFFFFFL);
    }

    int getIntByEntryId(int entryId) {
        return (int) (hashes.get(entryId) & 0xFFFFFFFFL);
    }

    float getFloat(ValuesNextPreparedForEmitting prepared, int index) {
        return Float.intBitsToFloat(getInt(prepared, index));
    }

    @Nullable
    ValuesPartitionedState.NextIndex buildPartitionIndex(CircuitBreaker breaker, int maxGroup) {
        return ValuesPartitionedState.NextIndex.build(breaker, hashes, maxGroup);
    }

    long ramBytesUsed() {
        return hashes.ramBytesUsed();
    }

    ValuesNextPreparedForEmitting prepareForEmitting(BlockFactory blockFactory, IntVector selected) {
        return ValuesNextPreparedForEmitting.build(blockFactory, selected, hashes);
    }

    long size() {
        return hashes.size();
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(hashes);
    }
}
