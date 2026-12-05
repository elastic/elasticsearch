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
import org.elasticsearch.common.util.LongHashTable;
import org.elasticsearch.common.util.PartitionedHashTable;

import java.util.Arrays;

/**
 * Keys that are mostly appended, see {@link LongLongRecentKeys}. The keys split into the same partitions as a
 * {@link LongSwissHash}, which resolves the keys that got more than one id when it combines them.
 */
public final class LongRecentKeys implements LongHashTable, PartitionedHashTable {
    private static final int RECENT_BITS = 10;

    private final CircuitBreaker breaker;
    /** The id last assigned to a key, by a few bits of its hash. */
    private final int[] recent = new int[1 << RECENT_BITS];
    private long[] keys = new long[0];
    private int size;

    public LongRecentKeys(CircuitBreaker breaker) {
        this.breaker = breaker;
        breaker.addEstimateBytesAndMaybeBreak((long) recent.length * Integer.BYTES, "LongRecentKeys");
    }

    @Override
    public long add(long key) {
        final int slot = (int) ((key * 0x9E3779B97F4A7C15L) >>> (Long.SIZE - RECENT_BITS));
        final int id = recent[slot];
        // an id left from before a clear is fine: a matching key at that id is still the same key
        if (id < size && keys[id] == key) {
            return -1 - id;
        }
        if (size == keys.length) {
            grow();
        }
        keys[size] = key;
        recent[slot] = size;
        return size++;
    }

    private void grow() {
        final int newLength = ArrayUtil.oversize(size + 1, Long.BYTES);
        breaker.addEstimateBytesAndMaybeBreak((long) newLength * Long.BYTES, "LongRecentKeys");
        final long[] old = keys;
        keys = Arrays.copyOf(old, newLength);
        breaker.addWithoutBreaking(-(long) old.length * Long.BYTES);
    }

    @Override
    public long find(long key) {
        throw new UnsupportedOperationException("keys can only be added and split");
    }

    @Override
    public long get(long id) {
        return keys[Math.toIntExact(id)];
    }

    @Override
    public long size() {
        return size;
    }

    @Override
    public void clear() {
        size = 0;
    }

    /**
     * Whether at most 5% of the keys repeat an earlier one, counted on the one in 64 keys that a hash picks.
     */
    public boolean mostlyDistinct() {
        final int[] sample = new int[Integer.highestOneBit(Math.max(size, 1024)) / 16];
        int sampled = 0;
        int repeats = 0;
        for (int id = 0; id < size; id++) {
            final long key = keys[id];
            final long hash = key * 0xD6E8FEB86659FD93L;
            if (hash >>> (Long.SIZE - 6) != 0) {
                continue;
            }
            sampled++;
            for (int slot = (int) (hash >>> 32) & (sample.length - 1);; slot = (slot + 1) & (sample.length - 1)) {
                final int other = sample[slot] - 1;
                if (other < 0) {
                    if (sampled > sample.length / 2) {
                        // the hash picked far more keys than one in 64: not a sample to judge by
                        return true;
                    }
                    sample[slot] = id + 1;
                    break;
                }
                if (keys[other] == key) {
                    repeats++;
                    break;
                }
            }
        }
        return repeats * 20 <= sampled;
    }

    @Override
    public PartitionedHashKeys splitPartition(CircuitBreaker breaker, PartitionSplitter partitionSplitter) {
        final int[] batchPartitionCounts = new int[NUM_PARTITIONS];
        final short[] shiftedIds = new short[PARTITION_WRITE_BATCH * NUM_PARTITIONS];
        int batchStart = 0;
        var partitionedKeys = new LongSwissHash.LongPartitionedHashKeys(breaker, Math.max(Math.ceilDiv(size, NUM_PARTITIONS), 1), false);
        final int[] partitionOffsets = partitionedKeys.partitionCounts;
        boolean success = false;
        try {
            for (int id = 0; id < size; id++) {
                final int p = LongSwissHash.partition(keys[id]);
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
    public boolean combinePartition(PartitionedHashKeys keys, int partitionIndex, int[] resultIds) {
        throw new UnsupportedOperationException("keys can only be added and split");
    }

    @Override
    public void close() {
        breaker.addWithoutBreaking(-((long) recent.length * Integer.BYTES + (long) keys.length * Long.BYTES));
        keys = new long[0];
        size = 0;
    }
}
