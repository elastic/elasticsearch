/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.blockhash.LongIntBlockHash;
import org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash.RawKeyLayout;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.swisshash.FixedLongsSwissHash;
import org.elasticsearch.swisshash.LongLongSwissHash;
import org.elasticsearch.swisshash.LongSwissHash;

import java.util.BitSet;
import java.util.concurrent.atomic.AtomicLong;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;

/**
 * Buffers raw single-valued rows partitioned into {@link PartitionedHashTable#NUM_PARTITIONS} buckets using the
 * exact same static hash/partition routing helpers as {@link org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash}.
 * <p>
 * All buffers use reserve-before-allocate circuit breaker accounting and lazy null tracking.
 */
public final class RawPartitionedBuffer {
    private static final int INITIAL_PARTITION_CAPACITY = 16;

    private static long arrayBytes(int length, int elementSize) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) elementSize * length);
    }

    private final CircuitBreaker breaker;
    private final RawKeyLayout keyLayout;
    private final GroupingAggregatorFunction.RawInputDesc[] descriptors;
    private PartitionedRawData data;

    public RawPartitionedBuffer(CircuitBreaker breaker, RawKeyLayout keyLayout, GroupingAggregatorFunction.RawInputDesc[] descriptors) {
        this.breaker = breaker;
        this.keyLayout = keyLayout;
        this.descriptors = descriptors;
        this.data = new PartitionedRawData(keyLayout, descriptors);
    }

    public int totalRows() {
        return data.totalRows;
    }

    public boolean isEmpty() {
        return data.totalRows == 0;
    }

    public long reservedBytes() {
        return data.reservedBytes.get();
    }

    /**
     * Scatters one input page into the 256 raw partitions.
     *
     * @return {@code true} if the page was accepted; {@code false} if any key block or aggregate-input block
     *         may have multivalued fields (caller must flush buffered raw rows and bail out to the partial path).
     */
    public boolean scatter(Page page) {
        final int[] keyChannels = keyLayout.channels();
        for (int ch : keyChannels) {
            if (page.getBlock(ch).mayHaveMultivaluedFields()) {
                return false;
            }
        }
        for (GroupingAggregatorFunction.RawInputDesc desc : descriptors) {
            if (desc.isCountAll() == false && page.getBlock(desc.channel()).mayHaveMultivaluedFields()) {
                return false;
            }
        }

        final int rowCount = page.getPositionCount();
        if (rowCount == 0) {
            return true;
        }

        final Block[] keyBlocks = new Block[keyChannels.length];
        for (int i = 0; i < keyChannels.length; i++) {
            keyBlocks[i] = page.getBlock(keyChannels[i]);
        }
        final Block[] aggBlocks = new Block[descriptors.length];
        for (int i = 0; i < descriptors.length; i++) {
            aggBlocks[i] = descriptors[i].isCountAll() ? null : page.getBlock(descriptors[i].channel());
        }

        final int wordCount = keyLayout.wordCount();
        final long[] rowWords = new long[wordCount];
        final PartitionedRawData d = this.data;

        for (int row = 0; row < rowCount; row++) {
            final int partition;
            boolean keyIsNull = false;
            long nullMask = 0L;

            switch (keyLayout.kind()) {
                case LONG -> {
                    LongBlock kb = (LongBlock) keyBlocks[0];
                    if (kb.isNull(row)) {
                        keyIsNull = true;
                        partition = 0;
                    } else {
                        long v = kb.getLong(kb.getFirstValueIndex(row));
                        rowWords[0] = v;
                        partition = LongSwissHash.partition(v);
                    }
                }
                case INT -> {
                    IntBlock kb = (IntBlock) keyBlocks[0];
                    if (kb.isNull(row)) {
                        keyIsNull = true;
                        partition = 0;
                    } else {
                        long v = kb.getInt(kb.getFirstValueIndex(row));
                        rowWords[0] = v;
                        partition = LongSwissHash.partition(v);
                    }
                }
                case LONG_INT -> {
                    LongBlock lb = (LongBlock) keyBlocks[0];
                    IntBlock ib = (IntBlock) keyBlocks[1];
                    boolean lNull = lb.isNull(row);
                    boolean iNull = ib.isNull(row);
                    long k0 = lNull ? 0L : lb.getLong(lb.getFirstValueIndex(row));
                    long k1 = iNull ? 0L : (ib.getInt(ib.getFirstValueIndex(row)) & LongIntBlockHash.WIDEN);
                    if (lNull) {
                        k1 |= LongIntBlockHash.LONG_NULL_MASK;
                    }
                    if (iNull) {
                        k1 |= LongIntBlockHash.INT_NULL_MASK;
                    }
                    rowWords[0] = k0;
                    rowWords[1] = k1;
                    partition = LongLongSwissHash.partition(LongLongSwissHash.hash(k0, k1));
                }
                case FIXED_LONGS -> {
                    for (int w = 0; w < wordCount; w++) {
                        rowWords[w] = 0L;
                    }
                    final int[] wordIdx = keyLayout.wordIdx();
                    final int[] bitShift = keyLayout.bitShift();
                    final ElementType[] types = keyLayout.types();
                    for (int g = 0; g < keyBlocks.length; g++) {
                        Block kb = keyBlocks[g];
                        if (kb.isNull(row)) {
                            nullMask |= 1L << g;
                            continue;
                        }
                        int vi = kb.getFirstValueIndex(row);
                        int w = wordIdx[g];
                        int shift = bitShift[g];
                        switch (types[g]) {
                            case LONG -> rowWords[w] = ((LongBlock) kb).getLong(vi);
                            case DOUBLE -> rowWords[w] = Double.doubleToRawLongBits(((DoubleBlock) kb).getDouble(vi));
                            case INT -> rowWords[w] |= Integer.toUnsignedLong(((IntBlock) kb).getInt(vi)) << shift;
                            case BOOLEAN -> rowWords[w] |= (((BooleanBlock) kb).getBoolean(vi) ? 1L : 0L) << shift;
                            case null -> throw new NullPointerException("element type must not be null");
                            case NULL, FLOAT, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST,
                                LONG_RANGE, DOUBLE_RANGE -> throw new IllegalStateException("unsupported fixed key type: " + types[g]);
                        }
                    }
                    partition = FixedLongsSwissHash.partition(FixedLongsSwissHash.hash64(rowWords, 0, wordCount, nullMask));
                }
                default -> throw new IllegalStateException("unexpected key kind: " + keyLayout.kind());
            }

            final int idx = d.counts[partition];
            d.ensureCapacity(breaker, partition, idx + 1);
            for (int w = 0; w < wordCount; w++) {
                d.keyWords[w][partition][idx] = rowWords[w];
            }
            if (keyIsNull) {
                d.setKeyNullFlag(breaker, partition, idx);
            }
            if (nullMask != 0L) {
                d.setKeyNullMask(breaker, partition, idx, nullMask);
            }
            for (int a = 0; a < descriptors.length; a++) {
                Block ab = aggBlocks[a];
                if (ab != null) {
                    d.rawInputs[a].append(breaker, partition, idx, ab, row);
                }
            }
            d.counts[partition] = idx + 1;
            d.totalRows++;
        }
        return true;
    }

    /**
     * Transfers all buffered partitions into a new {@link PartitionedRawAggregationBlock} and resets this buffer.
     * Ownership of every allocated array moves into the block with zero double-counting.
     */
    public PartitionedRawAggregationBlock takeToRawBlock(BlockFactory blockFactory) {
        final PartitionedRawData taken = this.data;
        this.data = new PartitionedRawData(keyLayout, descriptors);
        return new PartitionedRawAggregationBlock(blockFactory, taken);
    }

    /**
     * Releases all buffered arrays back to the breaker.
     */
    public void close() {
        data.releaseAll(breaker);
    }

    /**
     * Owns the per-partition raw key and aggregate-input arrays, supporting per-partition release and
     * zero-copy transfer of aggregate-input arrays into wrapper {@link Block}s.
     */
    public static final class PartitionedRawData {
        final RawKeyLayout keyLayout;
        final GroupingAggregatorFunction.RawInputDesc[] descriptors;
        final int[] counts = new int[NUM_PARTITIONS];
        final long[][][] keyWords;
        final boolean[][] keyNullFlags;
        final long[][] keyNullMasks;
        final RawInputColumn[] rawInputs;
        int totalRows;
        final AtomicLong reservedBytes = new AtomicLong();

        PartitionedRawData(RawKeyLayout keyLayout, GroupingAggregatorFunction.RawInputDesc[] descriptors) {
            this.keyLayout = keyLayout;
            this.descriptors = descriptors;
            this.keyWords = new long[keyLayout.wordCount()][NUM_PARTITIONS][];
            this.keyNullFlags = (keyLayout.kind() == org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash.RawKeyKind.LONG
                || keyLayout.kind() == org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash.RawKeyKind.INT)
                    ? new boolean[NUM_PARTITIONS][]
                    : null;
            this.keyNullMasks = keyLayout.trackNullMask() ? new long[NUM_PARTITIONS][] : null;
            this.rawInputs = new RawInputColumn[descriptors.length];
            for (int a = 0; a < descriptors.length; a++) {
                this.rawInputs[a] = new RawInputColumn(descriptors[a]);
            }
        }

        public RawKeyLayout keyLayout() {
            return keyLayout;
        }

        public GroupingAggregatorFunction.RawInputDesc[] descriptors() {
            return descriptors;
        }

        public int totalRows() {
            return totalRows;
        }

        public int rowsInPartition(int p) {
            return counts[p];
        }

        public long[][] keyWordsForPartition(int p) {
            final long[][] out = new long[keyWords.length][];
            for (int w = 0; w < keyWords.length; w++) {
                out[w] = keyWords[w][p];
            }
            return out;
        }

        public @Nullable boolean[] keyNullFlagsForPartition(int p) {
            return keyNullFlags != null ? keyNullFlags[p] : null;
        }

        public @Nullable long[] keyNullMasksForPartition(int p) {
            return keyNullMasks != null ? keyNullMasks[p] : null;
        }

        public boolean mayHaveNulls(int aggIndex, int p) {
            final RawInputColumn col = rawInputs[aggIndex];
            return col.nullBits != null && col.nullBits[p] != null;
        }

        /**
         * Transfers the raw input column for aggregator {@code aggIndex} in partition {@code p} into a {@link Block}
         * of exact length {@code rowCount}. For {@code COUNT(*)}, returns {@code null}.
         * Ownership of the underlying primitive array moves into the returned block with exact pre-adjusted breaker bytes.
         */
        public @Nullable Block takeRawInputBlock(BlockFactory blockFactory, CircuitBreaker breaker, int aggIndex, int p, int rowCount) {
            final RawInputColumn col = rawInputs[aggIndex];
            if (col.desc.isCountAll()) {
                return null;
            }
            final long[] nullBits = col.nullBits[p];
            final long nullBitsBytes = nullBits != null ? RamUsageEstimator.sizeOf(nullBits) : 0L;
            final ElementType type = col.desc.elementType();
            if (type == null) {
                // COUNT(col): only nullness matters.
                if (nullBits == null) {
                    return blockFactory.newConstantBooleanBlockWith(true, rowCount);
                }
                BitSet bs = toBitSet(nullBits, rowCount);
                boolean[] vals = new boolean[rowCount];
                Block b = blockFactory.newBooleanArrayBlock(vals, rowCount, null, bs, null);
                col.nullBits[p] = null;
                releaseBytes(breaker, nullBitsBytes);
                return b;
            }
            switch (type) {
                case LONG -> {
                    long[] arr = (long[]) col.values[p];
                    long arrBytes = RamUsageEstimator.sizeOf(arr);
                    if (nullBits == null) {
                        Block b = blockFactory.newLongArrayVector(arr, rowCount, arrBytes).asBlock();
                        col.values[p] = null;
                        reservedBytes.addAndGet(-arrBytes);
                        return b;
                    }
                    BitSet bs = toBitSet(nullBits, rowCount);
                    Block b = blockFactory.newLongArrayBlock(arr, rowCount, null, bs, null, arrBytes);
                    col.values[p] = null;
                    col.nullBits[p] = null;
                    reservedBytes.addAndGet(-arrBytes);
                    releaseBytes(breaker, nullBitsBytes);
                    return b;
                }
                case INT -> {
                    int[] arr = (int[]) col.values[p];
                    long arrBytes = RamUsageEstimator.sizeOf(arr);
                    if (nullBits == null) {
                        Block b = blockFactory.newIntArrayVector(arr, rowCount, arrBytes).asBlock();
                        col.values[p] = null;
                        reservedBytes.addAndGet(-arrBytes);
                        return b;
                    }
                    BitSet bs = toBitSet(nullBits, rowCount);
                    Block b = blockFactory.newIntArrayBlock(arr, rowCount, null, bs, null, arrBytes);
                    col.values[p] = null;
                    col.nullBits[p] = null;
                    reservedBytes.addAndGet(-arrBytes);
                    releaseBytes(breaker, nullBitsBytes);
                    return b;
                }
                case FLOAT -> {
                    float[] arr = (float[]) col.values[p];
                    long arrBytes = RamUsageEstimator.sizeOf(arr);
                    if (nullBits == null) {
                        Block b = blockFactory.newFloatArrayVector(arr, rowCount, arrBytes).asBlock();
                        col.values[p] = null;
                        reservedBytes.addAndGet(-arrBytes);
                        return b;
                    }
                    BitSet bs = toBitSet(nullBits, rowCount);
                    Block b = blockFactory.newFloatArrayBlock(arr, rowCount, null, bs, null, arrBytes);
                    col.values[p] = null;
                    col.nullBits[p] = null;
                    reservedBytes.addAndGet(-arrBytes);
                    releaseBytes(breaker, nullBitsBytes);
                    return b;
                }
                case DOUBLE -> {
                    double[] arr = (double[]) col.values[p];
                    long arrBytes = RamUsageEstimator.sizeOf(arr);
                    if (nullBits == null) {
                        Block b = blockFactory.newDoubleArrayVector(arr, rowCount, arrBytes).asBlock();
                        col.values[p] = null;
                        reservedBytes.addAndGet(-arrBytes);
                        return b;
                    }
                    BitSet bs = toBitSet(nullBits, rowCount);
                    Block b = blockFactory.newDoubleArrayBlock(arr, rowCount, null, bs, null, arrBytes);
                    col.values[p] = null;
                    col.nullBits[p] = null;
                    reservedBytes.addAndGet(-arrBytes);
                    releaseBytes(breaker, nullBitsBytes);
                    return b;
                }
                case BOOLEAN -> {
                    boolean[] arr = (boolean[]) col.values[p];
                    long arrBytes = RamUsageEstimator.sizeOf(arr);
                    if (nullBits == null) {
                        Block b = blockFactory.newBooleanArrayVector(arr, rowCount, arrBytes).asBlock();
                        col.values[p] = null;
                        reservedBytes.addAndGet(-arrBytes);
                        return b;
                    }
                    BitSet bs = toBitSet(nullBits, rowCount);
                    Block b = blockFactory.newBooleanArrayBlock(arr, rowCount, null, bs, null, arrBytes);
                    col.values[p] = null;
                    col.nullBits[p] = null;
                    reservedBytes.addAndGet(-arrBytes);
                    releaseBytes(breaker, nullBitsBytes);
                    return b;
                }
                case null -> throw new NullPointerException("element type must not be null");
                case NULL, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                    DOUBLE_RANGE -> throw new IllegalStateException("unsupported raw input type: " + type);
            }
        }

        private static BitSet toBitSet(long[] words, int rowCount) {
            BitSet bs = new BitSet(rowCount);
            for (int i = 0; i < rowCount; i++) {
                if ((words[i >>> 6] & (1L << i)) != 0L) {
                    bs.set(i);
                }
            }
            return bs;
        }

        void ensureCapacity(CircuitBreaker breaker, int p, int minCapacity) {
            final long[] existing = keyWords[0][p];
            final int oldCap = existing == null ? 0 : existing.length;
            if (oldCap >= minCapacity) {
                return;
            }
            final int newCap = oldCap == 0
                ? Math.max(INITIAL_PARTITION_CAPACITY, minCapacity)
                : ArrayUtil.oversize(minCapacity, Long.BYTES);
            for (int w = 0; w < keyWords.length; w++) {
                keyWords[w][p] = growLongArray(breaker, keyWords[w][p], oldCap, newCap);
            }
            if (keyNullFlags != null && keyNullFlags[p] != null) {
                keyNullFlags[p] = growBooleanArray(breaker, keyNullFlags[p], oldCap, newCap);
            }
            if (keyNullMasks != null && keyNullMasks[p] != null) {
                keyNullMasks[p] = growLongArray(breaker, keyNullMasks[p], oldCap, newCap);
            }
            for (RawInputColumn col : rawInputs) {
                col.grow(breaker, p, oldCap, newCap);
            }
        }

        void setKeyNullFlag(CircuitBreaker breaker, int p, int idx) {
            if (keyNullFlags[p] == null) {
                int cap = keyWords[0][p].length;
                long newBytes = arrayBytes(cap, 1);
                reserveBytes(breaker, newBytes);
                boolean allocated = false;
                try {
                    keyNullFlags[p] = new boolean[cap];
                    allocated = true;
                } finally {
                    if (allocated == false) {
                        releaseBytes(breaker, newBytes);
                    }
                }
            }
            keyNullFlags[p][idx] = true;
        }

        void setKeyNullMask(CircuitBreaker breaker, int p, int idx, long mask) {
            if (keyNullMasks[p] == null) {
                int cap = keyWords[0][p].length;
                long newBytes = arrayBytes(cap, Long.BYTES);
                reserveBytes(breaker, newBytes);
                boolean allocated = false;
                try {
                    keyNullMasks[p] = new long[cap];
                    allocated = true;
                } finally {
                    if (allocated == false) {
                        releaseBytes(breaker, newBytes);
                    }
                }
            }
            keyNullMasks[p][idx] = mask;
        }

        public void releasePartition(CircuitBreaker breaker, int p) {
            for (int w = 0; w < keyWords.length; w++) {
                if (keyWords[w][p] != null) {
                    long b = RamUsageEstimator.sizeOf(keyWords[w][p]);
                    keyWords[w][p] = null;
                    releaseBytes(breaker, b);
                }
            }
            if (keyNullFlags != null && keyNullFlags[p] != null) {
                long b = RamUsageEstimator.sizeOf(keyNullFlags[p]);
                keyNullFlags[p] = null;
                releaseBytes(breaker, b);
            }
            if (keyNullMasks != null && keyNullMasks[p] != null) {
                long b = RamUsageEstimator.sizeOf(keyNullMasks[p]);
                keyNullMasks[p] = null;
                releaseBytes(breaker, b);
            }
            for (RawInputColumn col : rawInputs) {
                col.releasePartition(breaker, this, p);
            }
            counts[p] = 0;
        }

        public void releaseAll(CircuitBreaker breaker) {
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                releasePartition(breaker, p);
            }
            totalRows = 0;
            long remaining = reservedBytes.get();
            assert remaining == 0L : "leaked raw partition bytes: " + remaining;
        }

        void reserveBytes(CircuitBreaker breaker, long bytes) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, "RawPartitionedBuffer");
            reservedBytes.addAndGet(bytes);
        }

        void releaseBytes(CircuitBreaker breaker, long bytes) {
            if (bytes > 0L) {
                reservedBytes.addAndGet(-bytes);
                breaker.addWithoutBreaking(-bytes, "RawPartitionedBuffer");
            }
        }

        private long[] growLongArray(CircuitBreaker breaker, @Nullable long[] old, int copyLen, int newCap) {
            long newBytes = arrayBytes(newCap, Long.BYTES);
            long oldBytes = old == null ? 0L : RamUsageEstimator.sizeOf(old);
            reserveBytes(breaker, newBytes);
            long[] next = null;
            try {
                next = new long[newCap];
                if (old != null) {
                    System.arraycopy(old, 0, next, 0, copyLen);
                }
                return next;
            } finally {
                if (next == null) {
                    releaseBytes(breaker, newBytes);
                } else {
                    releaseBytes(breaker, oldBytes);
                }
            }
        }

        private boolean[] growBooleanArray(CircuitBreaker breaker, @Nullable boolean[] old, int copyLen, int newCap) {
            long newBytes = arrayBytes(newCap, 1);
            long oldBytes = old == null ? 0L : RamUsageEstimator.sizeOf(old);
            reserveBytes(breaker, newBytes);
            boolean[] next = null;
            try {
                next = new boolean[newCap];
                if (old != null) {
                    System.arraycopy(old, 0, next, 0, copyLen);
                }
                return next;
            } finally {
                if (next == null) {
                    releaseBytes(breaker, newBytes);
                } else {
                    releaseBytes(breaker, oldBytes);
                }
            }
        }

        final class RawInputColumn {
            final GroupingAggregatorFunction.RawInputDesc desc;
            final Object[] values;
            final long[][] nullBits;

            RawInputColumn(GroupingAggregatorFunction.RawInputDesc desc) {
                this.desc = desc;
                this.values = (desc.isCountAll() || desc.elementType() == null) ? null : new Object[NUM_PARTITIONS];
                this.nullBits = desc.isCountAll() ? null : new long[NUM_PARTITIONS][];
            }

            void grow(CircuitBreaker breaker, int p, int oldCap, int newCap) {
                if (desc.isCountAll()) {
                    return;
                }
                if (values != null) {
                    values[p] = switch (desc.elementType()) {
                        case LONG -> growLongArray(breaker, (long[]) values[p], oldCap, newCap);
                        case INT -> growIntArray(breaker, (int[]) values[p], oldCap, newCap);
                        case FLOAT -> growFloatArray(breaker, (float[]) values[p], oldCap, newCap);
                        case DOUBLE -> growDoubleArray(breaker, (double[]) values[p], oldCap, newCap);
                        case BOOLEAN -> growBooleanArray(breaker, (boolean[]) values[p], oldCap, newCap);
                        case null -> throw new NullPointerException("element type must not be null");
                        case NULL, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                            DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + desc.elementType());
                    };
                }
                if (nullBits[p] != null) {
                    int newWords = (newCap + 63) >>> 6;
                    if (newWords > nullBits[p].length) {
                        nullBits[p] = growLongArray(breaker, nullBits[p], nullBits[p].length, newWords);
                    }
                }
            }

            void append(CircuitBreaker breaker, int p, int idx, Block block, int row) {
                if (block.isNull(row)) {
                    if (nullBits[p] == null) {
                        int cap = keyWords[0][p].length;
                        int words = (cap + 63) >>> 6;
                        long newBytes = arrayBytes(words, Long.BYTES);
                        reserveBytes(breaker, newBytes);
                        boolean allocated = false;
                        try {
                            nullBits[p] = new long[words];
                            allocated = true;
                        } finally {
                            if (allocated == false) {
                                releaseBytes(breaker, newBytes);
                            }
                        }
                    }
                    nullBits[p][idx >>> 6] |= 1L << idx;
                    return;
                }
                if (values == null) {
                    return;
                }
                int vi = block.getFirstValueIndex(row);
                switch (desc.elementType()) {
                    case LONG -> ((long[]) values[p])[idx] = ((LongBlock) block).getLong(vi);
                    case INT -> ((int[]) values[p])[idx] = ((IntBlock) block).getInt(vi);
                    case FLOAT -> ((float[]) values[p])[idx] = ((FloatBlock) block).getFloat(vi);
                    case DOUBLE -> ((double[]) values[p])[idx] = ((DoubleBlock) block).getDouble(vi);
                    case BOOLEAN -> ((boolean[]) values[p])[idx] = ((BooleanBlock) block).getBoolean(vi);
                    case null -> throw new NullPointerException("element type must not be null");
                    case NULL, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                        DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + desc.elementType());
                }
            }

            void releasePartition(CircuitBreaker breaker, PartitionedRawData owner, int p) {
                if (values != null && values[p] != null) {
                    long b = switch (desc.elementType()) {
                        case LONG -> RamUsageEstimator.sizeOf((long[]) values[p]);
                        case INT -> RamUsageEstimator.sizeOf((int[]) values[p]);
                        case FLOAT -> RamUsageEstimator.sizeOf((float[]) values[p]);
                        case DOUBLE -> RamUsageEstimator.sizeOf((double[]) values[p]);
                        case BOOLEAN -> RamUsageEstimator.sizeOf((boolean[]) values[p]);
                        case null -> throw new NullPointerException("element type must not be null");
                        case NULL, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                            DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + desc.elementType());
                    };
                    values[p] = null;
                    owner.releaseBytes(breaker, b);
                }
                if (nullBits != null && nullBits[p] != null) {
                    long b = RamUsageEstimator.sizeOf(nullBits[p]);
                    nullBits[p] = null;
                    owner.releaseBytes(breaker, b);
                }
            }

            private int[] growIntArray(CircuitBreaker breaker, @Nullable int[] old, int copyLen, int newCap) {
                long newBytes = arrayBytes(newCap, Integer.BYTES);
                long oldBytes = old == null ? 0L : RamUsageEstimator.sizeOf(old);
                reserveBytes(breaker, newBytes);
                int[] next = null;
                try {
                    next = new int[newCap];
                    if (old != null) {
                        System.arraycopy(old, 0, next, 0, copyLen);
                    }
                    return next;
                } finally {
                    if (next == null) {
                        releaseBytes(breaker, newBytes);
                    } else {
                        releaseBytes(breaker, oldBytes);
                    }
                }
            }

            private float[] growFloatArray(CircuitBreaker breaker, @Nullable float[] old, int copyLen, int newCap) {
                long newBytes = arrayBytes(newCap, Float.BYTES);
                long oldBytes = old == null ? 0L : RamUsageEstimator.sizeOf(old);
                reserveBytes(breaker, newBytes);
                float[] next = null;
                try {
                    next = new float[newCap];
                    if (old != null) {
                        System.arraycopy(old, 0, next, 0, copyLen);
                    }
                    return next;
                } finally {
                    if (next == null) {
                        releaseBytes(breaker, newBytes);
                    } else {
                        releaseBytes(breaker, oldBytes);
                    }
                }
            }

            private double[] growDoubleArray(CircuitBreaker breaker, @Nullable double[] old, int copyLen, int newCap) {
                long newBytes = arrayBytes(newCap, Double.BYTES);
                long oldBytes = old == null ? 0L : RamUsageEstimator.sizeOf(old);
                reserveBytes(breaker, newBytes);
                double[] next = null;
                try {
                    next = new double[newCap];
                    if (old != null) {
                        System.arraycopy(old, 0, next, 0, copyLen);
                    }
                    return next;
                } finally {
                    if (next == null) {
                        releaseBytes(breaker, newBytes);
                    } else {
                        releaseBytes(breaker, oldBytes);
                    }
                }
            }
        }
    }
}
