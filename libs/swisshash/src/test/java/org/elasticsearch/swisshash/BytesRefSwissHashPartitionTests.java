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
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class BytesRefSwissHashPartitionTests extends PartitionedHashTestCase {

    private static void addInput(BytesRefSwissHash hash, SumAgg agg, BytesRef[] keys, int[] values) {
        final int[] ids = new int[keys.length];
        for (int i = 0; i < keys.length; i++) {
            long id = hash.add(keys[i]);
            ids[i] = Math.toIntExact(id >= 0 ? id : -1 - id);
        }
        agg.ensureCapacity(Math.toIntExact(hash.size()));
        for (int v = 0; v < ids.length; v++) {
            agg.add(ids[v], values[v]);
        }
    }

    public void testPartitionFlat() {
        var recycler = new BytesRefSwissHashTests.TestRecycler();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(200)).withCircuitBreaking();
        CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        runPartitionTest(
            recycler,
            bigArrays,
            breaker,
            BytesRefSwissHash.FlatBytesRefPartitionedHashKeys.class,
            BytesRefSwissHash.PAGED_PARTITION_THRESHOLD_BYTES,
            false
        );
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testPartitionFlatFixedLength() {
        var recycler = new BytesRefSwissHashTests.TestRecycler();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(200)).withCircuitBreaking();
        CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        runPartitionTest(
            recycler,
            bigArrays,
            breaker,
            BytesRefSwissHash.FlatBytesRefPartitionedHashKeys.class,
            BytesRefSwissHash.PAGED_PARTITION_THRESHOLD_BYTES,
            true
        );
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private static final PartitionedHashTable.PartitionSplitter NOOP_SPLITTER = new PartitionedHashTable.PartitionSplitter() {
        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {}

        @Override
        public void release(CircuitBreaker breaker) {}
    };

    /** Flat partitions hold exactly the key bytes and offsets, with no growth slack, and the first-pass bookkeeping is released. */
    public void testFlatPartitionsAreExactlySized() {
        for (boolean fixedLength : new boolean[] { false, true }) {
            var recycler = new BytesRefSwissHashTests.TestRecycler();
            BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(200))
                .withCircuitBreaking();
            CircuitBreaker hashBreaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
            CircuitBreaker partitionBreaker = new LimitedBreaker("partitions", ByteSizeValue.ofMb(100));
            final int fixed = randomIntBetween(1, 32);
            try (var hash = new BytesRefSwissHash(recycler, hashBreaker, bigArrays)) {
                final int numKeys = randomIntBetween(2, 20_000);
                long keyBytes = 0;
                for (int i = 0; i < numKeys; i++) {
                    // The first two variable-length keys differ in length so the keys are never detected as fixed length.
                    final int len = fixedLength ? fixed : i < 2 ? i + 1 : randomIntBetween(0, 40);
                    byte[] bytes = new byte[len];
                    random().nextBytes(bytes);
                    if (hash.add(new BytesRef(bytes)) >= 0) {
                        keyBytes += bytes.length;
                    }
                }
                final int distinct = hash.size;
                var keys = hash.splitPartition(partitionBreaker, NOOP_SPLITTER);
                assertThat(keys, instanceOf(BytesRefSwissHash.FlatBytesRefPartitionedHashKeys.class));
                int total = 0;
                for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                    total += keys.keysInPartition(p);
                }
                assertThat(total, equalTo(distinct));
                long expected = (long) PartitionedHashTable.NUM_PARTITIONS * Integer.BYTES + keyBytes;
                if (fixedLength == false) {
                    expected += (long) (distinct + PartitionedHashTable.NUM_PARTITIONS) * Integer.BYTES;
                }
                assertThat("fixedLength=" + fixedLength, partitionBreaker.getUsed(), equalTo(expected));
                keys.releaseAll(partitionBreaker);
                assertThat(partitionBreaker.getUsed(), equalTo(0L));
            }
        }
    }

    /**
     * A table that received keys in bulk from another table's partitions does not tally them as they arrive, so splitting it
     * measures the keys instead. The partitions must still be exactly sized.
     */
    public void testFlatPartitionsAreExactlySizedAfterBulkMerge() {
        var recycler = new BytesRefSwissHashTests.TestRecycler();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(200)).withCircuitBreaking();
        CircuitBreaker hashBreaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        CircuitBreaker partitionBreaker = new LimitedBreaker("partitions", ByteSizeValue.ofMb(100));
        try (
            var source = new BytesRefSwissHash(recycler, hashBreaker, bigArrays);
            var merged = new BytesRefSwissHash(recycler, hashBreaker, bigArrays)
        ) {
            final int numKeys = randomIntBetween(1_000, 20_000);
            for (int i = 0; i < numKeys; i++) {
                // The first two keys differ in length so the keys are never detected as fixed length.
                byte[] bytes = new byte[i < 2 ? i + 1 : randomIntBetween(0, 40)];
                random().nextBytes(bytes);
                source.add(new BytesRef(bytes));
            }
            var sourceKeys = source.splitPartition(partitionBreaker, NOOP_SPLITTER);
            for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                merged.combinePartition(sourceKeys, p, new int[sourceKeys.keysInPartition(p)]);
            }
            sourceKeys.releaseAll(partitionBreaker);
            assertThat(partitionBreaker.getUsed(), equalTo(0L));
            assertThat(merged.size, equalTo(source.size));

            long keyBytes = 0;
            BytesRef scratch = new BytesRef();
            for (int id = 0; id < merged.size; id++) {
                keyBytes += merged.get(id, scratch).length;
            }
            var keys = merged.splitPartition(partitionBreaker, NOOP_SPLITTER);
            assertThat(keys, instanceOf(BytesRefSwissHash.FlatBytesRefPartitionedHashKeys.class));
            long expected = (long) PartitionedHashTable.NUM_PARTITIONS * Integer.BYTES + keyBytes + (long) (merged.size
                + PartitionedHashTable.NUM_PARTITIONS) * Integer.BYTES;
            assertThat(partitionBreaker.getUsed(), equalTo(expected));
            keys.releaseAll(partitionBreaker);
            assertThat(partitionBreaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * Callers such as {@code LongBytesRefBlockHash} split a separate array of packed keys using a hash that holds other keys, so
     * the partition sizes counted on insert describe the wrong keys and must not be used.
     */
    public void testFlatPartitionsAreExactlySizedForSeparateKeys() {
        var recycler = new BytesRefSwissHashTests.TestRecycler();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(200)).withCircuitBreaking();
        CircuitBreaker hashBreaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        CircuitBreaker partitionBreaker = new LimitedBreaker("partitions", ByteSizeValue.ofMb(100));
        try (var hash = new BytesRefSwissHash(recycler, hashBreaker, bigArrays); var separate = new BytesRefArray(16, bigArrays)) {
            final int hashKeys = randomIntBetween(10, 5_000);
            for (int i = 0; i < hashKeys; i++) {
                byte[] bytes = new byte[randomIntBetween(1, 40)];
                random().nextBytes(bytes);
                hash.add(new BytesRef(bytes));
            }
            final int numKeys = randomIntBetween(1_000, 20_000);
            long keyBytes = 0;
            for (int i = 0; i < numKeys; i++) {
                // The first two keys differ in length so the keys are never detected as fixed length.
                byte[] bytes = new byte[i < 2 ? i + 1 : randomIntBetween(0, 40)];
                random().nextBytes(bytes);
                separate.append(new BytesRef(bytes));
                keyBytes += bytes.length;
            }
            var keys = hash.splitPartition(partitionBreaker, separate, NOOP_SPLITTER);
            int total = 0;
            for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                total += keys.keysInPartition(p);
            }
            assertThat(total, equalTo(numKeys));
            long expected = (long) PartitionedHashTable.NUM_PARTITIONS * Integer.BYTES + keyBytes + (long) (numKeys
                + PartitionedHashTable.NUM_PARTITIONS) * Integer.BYTES;
            assertThat(partitionBreaker.getUsed(), equalTo(expected));
            keys.releaseAll(partitionBreaker);
            assertThat(partitionBreaker.getUsed(), equalTo(0L));
        }
    }

    /** A breaker that trips while sizing the partitions leaves nothing charged. */
    public void testFlatPartitionBreakerTripLeavesNothingCharged() {
        var recycler = new BytesRefSwissHashTests.TestRecycler();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(200)).withCircuitBreaking();
        CircuitBreaker hashBreaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        for (long limit : new long[] { 100, 20_000, 100_000 }) {
            CircuitBreaker partitionBreaker = new LimitedBreaker("partitions", ByteSizeValue.ofBytes(limit));
            try (var hash = new BytesRefSwissHash(recycler, hashBreaker, bigArrays)) {
                for (int i = 0; i < 10_000; i++) {
                    byte[] bytes = new byte[randomIntBetween(1, 40)];
                    random().nextBytes(bytes);
                    hash.add(new BytesRef(bytes));
                }
                expectThrows(CircuitBreakingException.class, () -> hash.splitPartition(partitionBreaker, NOOP_SPLITTER));
                assertThat("limit=" + limit, partitionBreaker.getUsed(), equalTo(0L));
            }
        }
    }

    public void testPartitionPaged() {
        var recycler = new BytesRefSwissHashTests.TestRecycler();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(300)).withCircuitBreaking();
        CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        runPartitionTest(recycler, bigArrays, breaker, BytesRefSwissHash.PagedBytesRefPartitionedHashKeys.class, 0L, false);
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private void runPartitionTest(
        BytesRefSwissHashTests.TestRecycler recycler,
        BigArrays bigArrays,
        CircuitBreaker breaker,
        Class<? extends BytesRefSwissHash.BytesRefPartitionedHashKeys> expectedType,
        long pagedPartitionBytesThreshold,
        boolean fixedLength
    ) {
        final int keyLength = fixedLength ? randomIntBetween(1, 32) : -1;
        final int partitionSize = randomIntBetween(128, 10 * 1024);
        var hash1 = new BytesRefSwissHash(recycler, breaker, bigArrays, pagedPartitionBytesThreshold);
        SumAgg agg1 = new SumAgg(breaker);
        var hash2 = new BytesRefSwissHash(recycler, breaker, bigArrays, pagedPartitionBytesThreshold);
        SumAgg agg2 = new SumAgg(breaker);
        List<PartitionedKeyAndAggs> gens = new ArrayList<>();
        try {
            int numBlocks = between(1, 1000);
            for (int i = 0; i < numBlocks; i++) {
                final int positions = between(1, 2048);
                final BytesRef[] keys = new BytesRef[positions];
                boolean collisions = fixedLength == false && randomBoolean();
                for (int v = 0; v < positions; v++) {
                    final int len = fixedLength ? keyLength : collisions ? randomIntBetween(1, 3) : randomIntBetween(10, 20);
                    final byte[] bytes = new byte[len];
                    random().nextBytes(bytes);
                    keys[v] = new BytesRef(bytes);
                }
                final int[] values = new int[positions];
                for (int v = 0; v < positions; v++) {
                    values[v] = randomIntBetween(-1000, 1000);
                }
                addInput(hash1, agg1, keys, values);
                addInput(hash2, agg2, keys, values);

                if (hash2.size() >= partitionSize) {
                    PartitionedKeyAndAggs gen = partition(breaker, hash2, hash2.size, agg2);
                    assertThat(gen.keys(), instanceOf(expectedType));
                    gens.add(gen);
                    hash2.clear();
                    agg2.clear();
                }
            }
            if (hash2.size > 0) {
                PartitionedKeyAndAggs gen = partition(breaker, hash2, hash2.size, agg2);
                assertThat(gen.keys(), instanceOf(expectedType));
                gens.add(gen);
                hash2.clear();
                agg2.clear();
            }
            var result1 = emit(hash1, agg1);
            hash1.close();
            hash1 = null;
            agg1.close();
            agg1 = null;
            var results2 = combinePartitions(breaker, hash2, agg2, gens);
            assertThat(result1, equalTo(results2));
        } finally {
            Releasables.close(hash1, hash2, agg1, agg2);
            gens.forEach(g -> g.release(breaker));
        }
    }

    Map<BytesRef, Long> combinePartitions(CircuitBreaker breaker, BytesRefSwissHash hash, SumAgg agg, List<PartitionedKeyAndAggs> gens) {
        int[] mergedIds = null;
        Map<BytesRef, Long> results = new HashMap<>();
        for (int partition = 0; partition < PartitionedHashTable.NUM_PARTITIONS; partition++) {
            hash.clear();
            agg.clear();
            int totalKeys = 0;
            for (var gen : gens) {
                totalKeys += gen.keys().keysInPartition(partition);
            }
            agg.ensureCapacity(totalKeys);
            for (var gen : gens) {
                int numKeys = gen.keys().keysInPartition(partition);
                if (mergedIds == null || mergedIds.length < numKeys) {
                    mergedIds = new int[ArrayUtil.oversize(numKeys, Integer.BYTES)];
                }
                boolean appendOnly = hash.combinePartition(gen.keys(), partition, mergedIds);
                gen.keys().releasePartition(breaker, partition);
                agg.combinePartition(gen.aggs(), partition, mergedIds, numKeys, appendOnly);
                gen.aggs().releasePartition(breaker, partition);
            }
            emit(hash, agg, results);
        }
        return results;
    }

    static Map<BytesRef, Long> emit(BytesRefSwissHash hash, SumAgg agg) {
        Map<BytesRef, Long> results = new HashMap<>(hash.size);
        emit(hash, agg, results);
        return results;
    }

    private static void emit(BytesRefSwissHash hash, SumAgg agg, Map<BytesRef, Long> into) {
        BytesRef scratch = new BytesRef();
        for (int id = 0; id < hash.size; id++) {
            BytesRef key = BytesRef.deepCopyOf(hash.get(id, scratch));
            Long prev = into.put(key, (long) agg.sums[id]);
            assert prev == null : "duplicate key across partitions: " + key.utf8ToString();
        }
    }
}
