/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.common.util.LongHashTable;
import org.elasticsearch.common.util.LongLongHashTable;
import org.elasticsearch.core.Nullable;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntUnaryOperator;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

/**
 * Shared partitioned storage and CSR index helpers for grouped {@code VALUES} aggregators.
 *
 * <p>Each partition stores a compact CSR representation of its groups' distinct values:
 * group {@code i} owns values at {@code [offsets[i], offsets[i + 1])}. An empty range
 * indicates a group that received no values (or only nulls) in that generation.
 *
 * <p>All intermediate and per-partition arrays are charged to the {@link CircuitBreaker}
 * supplied to {@link GroupingAggregatorFunction#createPartitioningSplitter(CircuitBreaker)}
 * and released immediately on partition release, full release, or splitter failure.
 */
final class ValuesPartitionedState {
    static final String LABEL = "ValuesAggregator#partition";

    private ValuesPartitionedState() {}

    static long bytesUsedByRefArray(int length) {
        return RamUsageEstimator.alignObjectSize(
            (long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * length
        );
    }

    static long bytesUsedByIntArray(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) length * Integer.BYTES);
    }

    static long bytesUsedByLongArray(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) length * Long.BYTES);
    }

    static long bytesUsedByByteArray(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length);
    }

    static long bytesUsedByBooleanArray(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length);
    }

    static int[] allocIntArray(CircuitBreaker breaker, int length) {
        long bytes = bytesUsedByIntArray(length);
        breaker.addEstimateBytesAndMaybeBreak(bytes, LABEL);
        try {
            return new int[length];
        } catch (Throwable t) {
            breaker.addWithoutBreaking(-bytes, LABEL);
            throw t;
        }
    }

    static int[] growIntArray(CircuitBreaker breaker, @Nullable int[] current, int minCount) {
        int newCount = ArrayUtil.oversize(Math.max(minCount, 16), Integer.BYTES);
        long newBytes = bytesUsedByIntArray(newCount);
        breaker.addEstimateBytesAndMaybeBreak(newBytes, LABEL);
        int[] next;
        try {
            next = current == null ? new int[newCount] : Arrays.copyOf(current, newCount);
        } catch (Throwable t) {
            breaker.addWithoutBreaking(-newBytes, LABEL);
            throw t;
        }
        if (current != null) {
            breaker.addWithoutBreaking(-bytesUsedByIntArray(current.length), LABEL);
        }
        return next;
    }

    static long[] growLongArray(CircuitBreaker breaker, @Nullable long[] current, int minCount) {
        int newCount = ArrayUtil.oversize(Math.max(minCount, 16), Long.BYTES);
        long newBytes = bytesUsedByLongArray(newCount);
        breaker.addEstimateBytesAndMaybeBreak(newBytes, LABEL);
        long[] next;
        try {
            next = current == null ? new long[newCount] : Arrays.copyOf(current, newCount);
        } catch (Throwable t) {
            breaker.addWithoutBreaking(-newBytes, LABEL);
            throw t;
        }
        if (current != null) {
            breaker.addWithoutBreaking(-bytesUsedByLongArray(current.length), LABEL);
        }
        return next;
    }

    static byte[] growByteArray(CircuitBreaker breaker, @Nullable byte[] current, int minCount) {
        int newCount = ArrayUtil.oversize(Math.max(minCount, 16), 1);
        long newBytes = bytesUsedByByteArray(newCount);
        breaker.addEstimateBytesAndMaybeBreak(newBytes, LABEL);
        byte[] next;
        try {
            next = current == null ? new byte[newCount] : Arrays.copyOf(current, newCount);
        } catch (Throwable t) {
            breaker.addWithoutBreaking(-newBytes, LABEL);
            throw t;
        }
        if (current != null) {
            breaker.addWithoutBreaking(-bytesUsedByByteArray(current.length), LABEL);
        }
        return next;
    }

    /**
     * One-shot CSR index over a {@code ValuesNext*} hash table built once before splitting batches,
     * so splitting runs in O(groups + entries) instead of scanning the hash table per batch.
     */
    static final class NextIndex {
        private final CircuitBreaker breaker;
        final int maxGroup;
        final int[] offsets; // length == maxGroup + 2; group g has entry ids in [offsets[g], offsets[g + 1])
        final int[] entryIds;
        private long reservedBytes;

        private NextIndex(CircuitBreaker breaker, int maxGroup, int[] offsets, int[] entryIds, long reservedBytes) {
            this.breaker = breaker;
            this.maxGroup = maxGroup;
            this.offsets = offsets;
            this.entryIds = entryIds;
            this.reservedBytes = reservedBytes;
        }

        @Nullable
        static NextIndex build(CircuitBreaker breaker, LongHashTable hashes, int maxGroup) {
            return build(breaker, Math.toIntExact(hashes.size()), maxGroup, id -> (int) (hashes.get(id) >>> Integer.SIZE));
        }

        @Nullable
        static NextIndex build(CircuitBreaker breaker, LongLongHashTable hashes, int maxGroup) {
            return build(breaker, Math.toIntExact(hashes.size()), maxGroup, id -> (int) hashes.getKey1(id));
        }

        @Nullable
        private static NextIndex build(CircuitBreaker breaker, int size, int maxGroup, IntUnaryOperator groupOfEntry) {
            if (size == 0 || maxGroup < 0) {
                return null;
            }
            int[] offsets = allocIntArray(breaker, maxGroup + 2);
            long reserved = bytesUsedByIntArray(offsets.length);
            try {
                for (int id = 0; id < size; id++) {
                    int group = groupOfEntry.applyAsInt(id);
                    if (group >= 0 && group <= maxGroup) {
                        offsets[group + 1]++;
                    }
                }
                int total = prefixSum(offsets, maxGroup);
                int[] entryIds = allocIntArray(breaker, total);
                reserved += bytesUsedByIntArray(entryIds.length);
                for (int id = 0; id < size; id++) {
                    int group = groupOfEntry.applyAsInt(id);
                    if (group >= 0 && group <= maxGroup) {
                        entryIds[offsets[group]++] = id;
                    }
                }
                shiftOffsetsRight(offsets, maxGroup);
                return new NextIndex(breaker, maxGroup, offsets, entryIds, reserved);
            } catch (Throwable t) {
                breaker.addWithoutBreaking(-reserved, LABEL);
                throw t;
            }
        }

        int start(int group) {
            return group >= 0 && group <= maxGroup ? offsets[group] : 0;
        }

        int end(int group) {
            return group >= 0 && group <= maxGroup ? offsets[group + 1] : 0;
        }

        void release() {
            if (reservedBytes != 0) {
                breaker.addWithoutBreaking(-reservedBytes, LABEL);
                reservedBytes = 0;
            }
        }

        private static int prefixSum(int[] offsets, int maxGroup) {
            for (int g = 0; g <= maxGroup; g++) {
                offsets[g + 1] += offsets[g];
            }
            return offsets[maxGroup + 1];
        }

        private static void shiftOffsetsRight(int[] offsets, int maxGroup) {
            for (int g = maxGroup; g >= 0; g--) {
                offsets[g + 1] = offsets[g];
            }
            offsets[0] = 0;
        }
    }

    /** Partitioned storage for 32-bit values ({@code int}, {@code float} bits, and {@code BytesRef} ordinals). */
    static final class IntState implements GroupingAggregatorFunction.PartitionedState {
        private static final long BASE_RAM = RamUsageEstimator.shallowSizeOfInstance(IntState.class);

        final int[][] offsets;
        final int[][] values;
        private final boolean[] hasEmpty;
        private final int[] valueUsed;
        @Nullable
        final BytesRefArray sharedDict;
        private final AtomicInteger unreleasedCount = new AtomicInteger(NUM_PARTITIONS);
        private final AtomicBoolean dictClosed = new AtomicBoolean();
        private long baseBytes;

        IntState(CircuitBreaker breaker, @Nullable BytesRefArray sharedDict) {
            long bytes = BASE_RAM + bytesUsedByRefArray(NUM_PARTITIONS) // offsets
                + bytesUsedByRefArray(NUM_PARTITIONS) // values
                + bytesUsedByBooleanArray(NUM_PARTITIONS) // hasEmpty
                + bytesUsedByIntArray(NUM_PARTITIONS); // valueUsed
            breaker.addEstimateBytesAndMaybeBreak(bytes, LABEL);
            try {
                this.offsets = new int[NUM_PARTITIONS][];
                this.values = new int[NUM_PARTITIONS][];
                this.hasEmpty = new boolean[NUM_PARTITIONS];
                this.valueUsed = new int[NUM_PARTITIONS];
            } catch (Throwable t) {
                breaker.addWithoutBreaking(-bytes, LABEL);
                throw t;
            }
            this.baseBytes = bytes;
            this.sharedDict = sharedDict;
        }

        void ensureOffsetCapacity(CircuitBreaker breaker, int p, int minCount) {
            int[] current = offsets[p];
            if (current != null && current.length >= minCount) {
                return;
            }
            offsets[p] = growIntArray(breaker, current, minCount);
        }

        void ensureValueCapacity(CircuitBreaker breaker, int p, int minCount) {
            int[] current = values[p];
            if (current != null && current.length >= minCount) {
                return;
            }
            values[p] = growIntArray(breaker, current, minCount);
        }

        void appendGroup(CircuitBreaker breaker, int p, int localIdx, int firstVal, NextIndex nextIndex, ValuesNextLong nextValues) {
            int nextStart = nextIndex != null ? nextIndex.start(localIdx) : 0;
            int nextEnd = nextIndex != null ? nextIndex.end(localIdx) : 0;
            int needed = 1 + (nextEnd - nextStart);
            int used = valueUsed[p];
            ensureValueCapacity(breaker, p, used + needed);
            int[] dst = values[p];
            dst[used++] = firstVal;
            for (int n = nextStart; n < nextEnd; n++) {
                dst[used++] = nextValues.getIntByEntryId(nextIndex.entryIds[n]);
            }
            valueUsed[p] = used;
        }

        void setGroupEnd(int p, int keyPos) {
            offsets[p][keyPos + 1] = valueUsed[p];
        }

        void markEmpty(int p) {
            hasEmpty[p] = true;
        }

        @Override
        public boolean hasAllValues(int partition) {
            return hasEmpty[partition] == false;
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            long released = 0;
            if (offsets[partition] != null) {
                released += bytesUsedByIntArray(offsets[partition].length);
                offsets[partition] = null;
            }
            if (values[partition] != null) {
                released += bytesUsedByIntArray(values[partition].length);
                values[partition] = null;
            }
            if (released != 0) {
                breaker.addWithoutBreaking(-released, LABEL);
            }
            if (unreleasedCount.decrementAndGet() == 0) {
                closeSharedDict();
            }
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            long released = baseBytes;
            baseBytes = 0;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                if (offsets[p] != null) {
                    released += bytesUsedByIntArray(offsets[p].length);
                    offsets[p] = null;
                }
                if (values[p] != null) {
                    released += bytesUsedByIntArray(values[p].length);
                    values[p] = null;
                }
            }
            if (released != 0) {
                breaker.addWithoutBreaking(-released, LABEL);
            }
            closeSharedDict();
        }

        private void closeSharedDict() {
            if (sharedDict != null && dictClosed.compareAndSet(false, true)) {
                sharedDict.close();
            }
        }
    }

    /** Partitioned storage for 64-bit values ({@code long} and {@code double} bits). */
    static final class LongState implements GroupingAggregatorFunction.PartitionedState {
        private static final long BASE_RAM = RamUsageEstimator.shallowSizeOfInstance(LongState.class);

        final int[][] offsets;
        final long[][] values;
        private final boolean[] hasEmpty;
        private final int[] valueUsed;
        private long baseBytes;

        LongState(CircuitBreaker breaker) {
            long bytes = BASE_RAM + bytesUsedByRefArray(NUM_PARTITIONS) // offsets
                + bytesUsedByRefArray(NUM_PARTITIONS) // values
                + bytesUsedByBooleanArray(NUM_PARTITIONS) // hasEmpty
                + bytesUsedByIntArray(NUM_PARTITIONS); // valueUsed
            breaker.addEstimateBytesAndMaybeBreak(bytes, LABEL);
            try {
                this.offsets = new int[NUM_PARTITIONS][];
                this.values = new long[NUM_PARTITIONS][];
                this.hasEmpty = new boolean[NUM_PARTITIONS];
                this.valueUsed = new int[NUM_PARTITIONS];
            } catch (Throwable t) {
                breaker.addWithoutBreaking(-bytes, LABEL);
                throw t;
            }
            this.baseBytes = bytes;
        }

        void ensureOffsetCapacity(CircuitBreaker breaker, int p, int minCount) {
            int[] current = offsets[p];
            if (current != null && current.length >= minCount) {
                return;
            }
            offsets[p] = growIntArray(breaker, current, minCount);
        }

        void ensureValueCapacity(CircuitBreaker breaker, int p, int minCount) {
            long[] current = values[p];
            if (current != null && current.length >= minCount) {
                return;
            }
            values[p] = growLongArray(breaker, current, minCount);
        }

        void appendGroup(CircuitBreaker breaker, int p, int groupId, long firstVal, NextIndex nextIndex, ValuesNextLongLong nextValues) {
            int nextStart = nextIndex != null ? nextIndex.start(groupId) : 0;
            int nextEnd = nextIndex != null ? nextIndex.end(groupId) : 0;
            int needed = 1 + (nextEnd - nextStart);
            int used = valueUsed[p];
            ensureValueCapacity(breaker, p, used + needed);
            long[] dst = values[p];
            dst[used++] = firstVal;
            for (int n = nextStart; n < nextEnd; n++) {
                dst[used++] = nextValues.getLongByEntryId(nextIndex.entryIds[n]);
            }
            valueUsed[p] = used;
        }

        void setGroupEnd(int p, int keyPos) {
            offsets[p][keyPos + 1] = valueUsed[p];
        }

        void markEmpty(int p) {
            hasEmpty[p] = true;
        }

        @Override
        public boolean hasAllValues(int partition) {
            return hasEmpty[partition] == false;
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            long released = 0;
            if (offsets[partition] != null) {
                released += bytesUsedByIntArray(offsets[partition].length);
                offsets[partition] = null;
            }
            if (values[partition] != null) {
                released += bytesUsedByLongArray(values[partition].length);
                values[partition] = null;
            }
            if (released != 0) {
                breaker.addWithoutBreaking(-released, LABEL);
            }
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            long released = baseBytes;
            baseBytes = 0;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                if (offsets[p] != null) {
                    released += bytesUsedByIntArray(offsets[p].length);
                    offsets[p] = null;
                }
                if (values[p] != null) {
                    released += bytesUsedByLongArray(values[p].length);
                    values[p] = null;
                }
            }
            if (released != 0) {
                breaker.addWithoutBreaking(-released, LABEL);
            }
        }
    }

    /** Callback helper providing a single group's first value into {@link IntState} or {@link LongState}. */
    @FunctionalInterface
    interface IntGroupReader {
        boolean hasValue(int groupId);
    }

    @FunctionalInterface
    interface IntFirstValue {
        int get(int groupId);
    }

    @FunctionalInterface
    interface LongFirstValue {
        long get(int groupId);
    }

    static GroupingAggregatorFunction.PartitionSplitter newIntSplitter(
        CircuitBreaker breaker,
        ValuesNextLong nextValues,
        int maxGroupId,
        @Nullable BytesRefArray sharedDict,
        IntGroupReader hasValue,
        IntFirstValue firstValue
    ) {
        if (sharedDict != null) {
            sharedDict.incRef();
        }
        NextIndex nextIndex = null;
        IntState state = null;
        boolean success = false;
        try {
            nextIndex = nextValues.buildPartitionIndex(breaker, maxGroupId);
            state = new IntState(breaker, sharedDict);
            success = true;
        } finally {
            if (success == false) {
                if (nextIndex != null) {
                    nextIndex.release();
                }
                if (state != null) {
                    state.releaseAll(breaker);
                } else if (sharedDict != null) {
                    sharedDict.close();
                }
            }
        }
        final NextIndex index = nextIndex;
        final IntState target = state;
        return new GroupingAggregatorFunction.PartitionSplitter() {
            private NextIndex csr = index;
            private IntState out = target;

            @Override
            public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    int count = batchPartitionCounts[p];
                    if (count == 0) {
                        continue;
                    }
                    int keyBase = partitionOffsets[p];
                    out.ensureOffsetCapacity(breaker, p, keyBase + count + 1);
                    int base = p * PARTITION_WRITE_BATCH;
                    for (int i = 0; i < count; i++) {
                        int groupId = firstId + shiftedIds[base + i];
                        if (hasValue.hasValue(groupId)) {
                            out.appendGroup(breaker, p, groupId, firstValue.get(groupId), csr, nextValues);
                        } else {
                            out.markEmpty(p);
                        }
                        out.setGroupEnd(p, keyBase + i);
                    }
                }
            }

            @Override
            public GroupingAggregatorFunction.PartitionedState finish() {
                if (csr != null) {
                    csr.release();
                    csr = null;
                }
                IntState result = out;
                out = null;
                return result;
            }

            @Override
            public void release(CircuitBreaker b) {
                if (csr != null) {
                    csr.release();
                    csr = null;
                }
                if (out != null) {
                    out.releaseAll(b);
                    out = null;
                }
            }
        };
    }

    static GroupingAggregatorFunction.PartitionSplitter newLongSplitter(
        CircuitBreaker breaker,
        ValuesNextLongLong nextValues,
        int maxGroupId,
        IntGroupReader hasValue,
        LongFirstValue firstValue
    ) {
        NextIndex nextIndex = null;
        LongState state = null;
        boolean success = false;
        try {
            nextIndex = nextValues.buildPartitionIndex(breaker, maxGroupId);
            state = new LongState(breaker);
            success = true;
        } finally {
            if (success == false) {
                if (nextIndex != null) {
                    nextIndex.release();
                }
                if (state != null) {
                    state.releaseAll(breaker);
                }
            }
        }
        final NextIndex index = nextIndex;
        final LongState target = state;
        return new GroupingAggregatorFunction.PartitionSplitter() {
            private NextIndex csr = index;
            private LongState out = target;

            @Override
            public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    int count = batchPartitionCounts[p];
                    if (count == 0) {
                        continue;
                    }
                    int keyBase = partitionOffsets[p];
                    out.ensureOffsetCapacity(breaker, p, keyBase + count + 1);
                    int base = p * PARTITION_WRITE_BATCH;
                    for (int i = 0; i < count; i++) {
                        int groupId = firstId + shiftedIds[base + i];
                        if (hasValue.hasValue(groupId)) {
                            out.appendGroup(breaker, p, groupId, firstValue.get(groupId), csr, nextValues);
                        } else {
                            out.markEmpty(p);
                        }
                        out.setGroupEnd(p, keyBase + i);
                    }
                }
            }

            @Override
            public GroupingAggregatorFunction.PartitionedState finish() {
                if (csr != null) {
                    csr.release();
                    csr = null;
                }
                LongState result = out;
                out = null;
                return result;
            }

            @Override
            public void release(CircuitBreaker b) {
                if (csr != null) {
                    csr.release();
                    csr = null;
                }
                if (out != null) {
                    out.releaseAll(b);
                    out = null;
                }
            }
        };
    }
}
