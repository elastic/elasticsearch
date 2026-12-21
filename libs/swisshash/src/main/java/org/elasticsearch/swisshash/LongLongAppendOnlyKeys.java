/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.swisshash;

import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.PartitionedHashTable.PartitionSplitter;
import org.elasticsearch.common.util.PartitionedHashTable.PartitionedHashKeys;
import org.elasticsearch.core.Releasable;

import java.util.Arrays;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

/**
 * The append only side of {@link LongLongSwissHash} that store keys without looking for duplicates, and split into the same
 * partitions as a {@link LongLongSwissHash}. The id of a key is its position.
 */
public final class LongLongAppendOnlyKeys implements Releasable {
    private final CircuitBreaker breaker;
    private long[] keys = new long[0];
    private int size;

    public LongLongAppendOnlyKeys(CircuitBreaker breaker) {
        this.breaker = breaker;
    }

    public void ensureCapacity(int additionalKeys) {
        final int minLength = Math.multiplyExact(Math.addExact(size, additionalKeys), 2);
        if (keys.length < minLength) {
            final int newLength = ArrayUtil.oversize(minLength, Long.BYTES);
            breaker.addEstimateBytesAndMaybeBreak((long) newLength * Long.BYTES, "LongLongAppendOnlyKeys");
            final long[] old = keys;
            keys = Arrays.copyOf(old, newLength);
            breaker.addWithoutBreaking(-(long) old.length * Long.BYTES);
        }
    }

    /**
     * Appends a key. The caller must have called {@link #ensureCapacity} for it.
     */
    public void append(long key1, long key2) {
        keys[size * 2] = key1;
        keys[size * 2 + 1] = key2;
        size++;
    }

    public int size() {
        return size;
    }

    public void clear() {
        size = 0;
    }

    public PartitionedHashKeys splitPartition(CircuitBreaker breaker, PartitionSplitter partitionSplitter) {
        final int[] batchPartitionCounts = new int[NUM_PARTITIONS];
        final short[] shiftedIds = new short[PARTITION_WRITE_BATCH * NUM_PARTITIONS];
        int batchStart = 0;
        var partitionedKeys = new LongLongSwissHash.LongLongPartitionedHashKeys(breaker, Math.max(Math.ceilDiv(size, NUM_PARTITIONS), 1));
        partitionedKeys.distinct = false;
        final int[] partitionOffsets = partitionedKeys.partitionCounts;
        boolean success = false;
        try {
            for (int id = 0; id < size; id++) {
                final int p = LongLongSwissHash.partition(LongLongSwissHash.hash(keys[id * 2], keys[id * 2 + 1]));
                if (batchPartitionCounts[p] == PARTITION_WRITE_BATCH) {
                    partitionedKeys.splitKeys(breaker, keys, batchStart, shiftedIds, batchPartitionCounts);
                    partitionSplitter.split(batchStart, shiftedIds, id - batchStart, batchPartitionCounts, partitionOffsets);
                    for (int i = 0; i < NUM_PARTITIONS; i++) {
                        partitionOffsets[i] += batchPartitionCounts[i];
                    }
                    batchStart = id;
                    Arrays.fill(batchPartitionCounts, 0);
                }
                shiftedIds[p * PARTITION_WRITE_BATCH + batchPartitionCounts[p]++] = (short) (id - batchStart);
            }
            partitionedKeys.splitKeys(breaker, keys, batchStart, shiftedIds, batchPartitionCounts);
            partitionSplitter.split(batchStart, shiftedIds, size - batchStart, batchPartitionCounts, partitionOffsets);
            for (int i = 0; i < NUM_PARTITIONS; i++) {
                partitionOffsets[i] += batchPartitionCounts[i];
            }
            success = true;
        } finally {
            if (success == false) {
                partitionedKeys.releaseAll(breaker);
            }
        }
        return partitionedKeys;
    }

    @Override
    public void close() {
        breaker.addWithoutBreaking(-(long) keys.length * Long.BYTES);
        keys = new long[0];
        size = 0;
    }
}
