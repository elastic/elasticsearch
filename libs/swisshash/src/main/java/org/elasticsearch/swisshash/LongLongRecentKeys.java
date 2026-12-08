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
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.LongLongHashTable;
import org.elasticsearch.common.util.PartitionedHashTable;

import java.util.Arrays;

/**
 * Keys that are mostly appended: a key is only compared with the key that last hashed to the same one of a few recent
 * entries. Repeats that are close together get the same id, while a key seen further back gets a new one, which keeps
 * adding keys in the CPU caches when most of them are new anyway. The keys split into the same partitions as a
 * {@link LongLongSwissHash}, which resolves the keys that got more than one id when it combines them.
 */
public final class LongLongRecentKeys implements LongLongHashTable, PartitionedHashTable {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(LongLongRecentKeys.class);
    private static final int RECENT_BITS = 10;

    private final CircuitBreaker breaker;
    /** The id last assigned to a key, by a few bits of its hash. */
    private final int[] recent = new int[1 << RECENT_BITS];
    private long[] keys = new long[0];
    private int size;

    public LongLongRecentKeys(CircuitBreaker breaker) {
        this.breaker = breaker;
        breaker.addEstimateBytesAndMaybeBreak((long) recent.length * Integer.BYTES, "LongLongRecentKeys");
    }

    @Override
    public long add(long key1, long key2) {
        ensureCapacity(1);
        final int before = size;
        final int id = addKey(key1, key2);
        return size > before ? id : -1 - id;
    }

    @Override
    public boolean supportBulkAdd() {
        return true;
    }

    @Override
    public void bulkAdd(long[] key1s, long[] key2s, int[] ids, int length) {
        ensureCapacity(length);
        for (int i = 0; i < length; i++) {
            ids[i] = addKey(key1s[i], key2s[i]);
        }
    }

    private int addKey(long key1, long key2) {
        final int slot = slot(key1, key2);
        final int id = recent[slot];
        // an id left from before a clear is fine: a matching key at that id is still the same key
        if (id < size && keys[id * 2] == key1 && keys[id * 2 + 1] == key2) {
            return id;
        }
        keys[size * 2] = key1;
        keys[size * 2 + 1] = key2;
        recent[slot] = size;
        return size++;
    }

    private static int slot(long key1, long key2) {
        return (int) (((key1 ^ key2) * 0x9E3779B97F4A7C15L) >>> (Long.SIZE - RECENT_BITS));
    }

    private void ensureCapacity(int additionalKeys) {
        final int minLength = Math.multiplyExact(Math.addExact(size, additionalKeys), 2);
        if (keys.length < minLength) {
            final int newLength = ArrayUtil.oversize(minLength, Long.BYTES);
            breaker.addEstimateBytesAndMaybeBreak((long) newLength * Long.BYTES, "LongLongRecentKeys");
            final long[] old = keys;
            keys = Arrays.copyOf(old, newLength);
            breaker.addWithoutBreaking(-(long) old.length * Long.BYTES);
        }
    }

    @Override
    public long find(long key1, long key2) {
        throw new UnsupportedOperationException("keys can only be added and split");
    }

    @Override
    public long getKey1(long id) {
        return keys[Math.toIntExact(id) * 2];
    }

    @Override
    public long getKey2(long id) {
        return keys[Math.toIntExact(id) * 2 + 1];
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
            final long key1 = keys[id * 2];
            final long key2 = keys[id * 2 + 1];
            final long hash = (key1 ^ key2) * 0x9E3779B97F4A7C15L;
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
                if (keys[other * 2] == key1 && keys[other * 2 + 1] == key2) {
                    repeats++;
                    break;
                }
            }
        }
        return repeats * 20 <= sampled;
    }

    @Override
    public PartitionedHashKeys splitPartition(CircuitBreaker breaker, PartitionSplitter partitionSplitter) {
        return split(breaker, partitionSplitter, false);
    }

    /** See {@link LongLongSwissHash#split}. */
    public PartitionedHashKeys split(CircuitBreaker breaker, PartitionSplitter partitionSplitter, boolean intKey2) {
        final int[] batchPartitionCounts = new int[NUM_PARTITIONS];
        final short[] shiftedIds = new short[PARTITION_WRITE_BATCH * NUM_PARTITIONS];
        int batchStart = 0;
        var partitionedKeys = LongLongSwissHash.PartitionedKeys.create(
            breaker,
            Math.max(Math.ceilDiv(size, NUM_PARTITIONS), 1),
            false,
            intKey2
        );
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
    public boolean combinePartition(PartitionedHashKeys keys, int partitionIndex, int[] resultIds) {
        throw new UnsupportedOperationException("keys can only be added and split");
    }

    @Override
    public long ramBytesUsed() {
        return BASE_RAM_BYTES_USED + RamUsageEstimator.sizeOf(recent) + RamUsageEstimator.sizeOf(keys);
    }

    @Override
    public void close() {
        breaker.addWithoutBreaking(-((long) recent.length * Integer.BYTES + (long) keys.length * Long.BYTES));
        keys = new long[0];
        size = 0;
    }
}
