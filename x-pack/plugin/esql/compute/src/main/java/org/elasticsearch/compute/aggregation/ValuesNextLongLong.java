/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.LongLongHashTable;
import org.elasticsearch.compute.aggregation.blockhash.HashImplFactory;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * Helper for the {@link ValuesLongAggregator} and {@link ValuesDoubleAggregator}
 * collecting values after the first in each group are collected in a hash, keyed
 * by the pair of groupId and value.
 */
public class ValuesNextLongLong implements Releasable {
    private final BlockFactory blockFactory;
    private final LongLongHashTable hashes;

    public ValuesNextLongLong(BlockFactory blockFactory) {
        this.blockFactory = blockFactory;
        this.hashes = HashImplFactory.newLongLongHash(blockFactory);
    }

    /**
     * Records {@code (groupId, v)} and returns {@code true} if the pair was newly inserted.
     */
    boolean add(int groupId, long v) {
        return hashes.add(groupId, v) >= 0;
    }

    /**
     * Adds {@code length} {@code (groupId, v)} pairs in bulk, writing raw signed ids into {@code rawIds}.
     */
    void bulkAddRaw(long[] groupIds, long[] values, int[] rawIds, int length) {
        hashes.bulkAddRaw(groupIds, values, rawIds, length);
    }

    /**
     * Records {@code (groupId, v)} using IEEE bit representation and returns {@code true} if the pair was newly inserted.
     */
    boolean add(int groupId, double v) {
        return add(groupId, Double.doubleToLongBits(v));
    }

    long getLong(ValuesNextPreparedForEmitting prepared, int index) {
        return hashes.getKey2(prepared.ids[index]);
    }

    long getLongByEntryId(int entryId) {
        return hashes.getKey2(entryId);
    }

    double getDouble(ValuesNextPreparedForEmitting prepared, int index) {
        return Double.longBitsToDouble(getLong(prepared, index));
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
