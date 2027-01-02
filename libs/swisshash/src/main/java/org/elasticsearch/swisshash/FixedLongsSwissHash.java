/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.swisshash;

import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.VectorSpecies;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Single-probe SwissHash table for fixed-width composite keys packed into {@code 1..MAX_WORDS} {@code long} words
 * plus an optional lazy null bitmask (one {@code byte} for {@code <= 8} columns, one {@code long} for {@code <= 64}).
 *
 * <p>Keys live in {@code id}-indexed {@code long[][]} pages owned directly by this instance (never released on grow),
 * while {@code SmallCore}/{@code BigCore} hold only slot-indexed metadata so rehash copies {@code (id, hash32, control)}
 * without touching key pages. Partitioning stores only keys (and null masks when present) and recomputes hashes on
 * {@code splitPartition}/{@code combinePartition} to avoid carrying extra per-key hash/control arrays.
 */
public final class FixedLongsSwissHash extends SwissHash implements Accountable, PartitionedHashTable, Releasable {

    static final VectorSpecies<Byte> BS = ByteVector.SPECIES_128;
    private static final int BYTE_VECTOR_LANES = BS.vectorByteSize();

    private static final int PAGE_SHIFT = 14;
    private static final int PAGE_MASK = PageCacheRecycler.PAGE_SIZE_IN_BYTES - 1;

    public static final int MAX_WORDS = 8;
    static final int ENTRIES_PER_PAGE_SHIFT = 10;
    static final int ENTRIES_PER_PAGE = 1 << ENTRIES_PER_PAGE_SHIFT; // 1024
    private static final int ENTRIES_PER_PAGE_MASK = ENTRIES_PER_PAGE - 1;

    static final int INITIAL_CAPACITY = 1024;
    static final int MAX_SIZE = (int) (MAX_CAPACITY * BigCore.FILL_FACTOR);

    /**
     * Table capacity above which batch prefetching pays off (exceeds L2).
     */
    static final int PREFETCH_THRESHOLD = (int) ((1 << 17) * BigCore.FILL_FACTOR);

    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(FixedLongsSwissHash.class);
    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());
    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.nativeOrder());

    private static final long[] WORD_SEEDS = new long[] {
        0x517CC1B727220A95L,
        0x9E3779B97F4A7C15L,
        0xBF58476D1CE4E5B9L,
        0x94D049BB133111EBL,
        0xD6E8FEB86659FD93L,
        0xA24BAED4963EE407L,
        0x9FB21C651E98DF25L,
        0xCF1BBCDCB7A56463L };

    static {
        if (PageCacheRecycler.PAGE_SIZE_IN_BYTES >> PAGE_SHIFT != 1) {
            throw new AssertionError("bad constants");
        }
        if (Integer.highestOneBit(INITIAL_CAPACITY) != INITIAL_CAPACITY) {
            throw new AssertionError("INITIAL_CAPACITY must be power of two");
        }
        if (WORD_SEEDS.length != MAX_WORDS) {
            throw new AssertionError("WORD_SEEDS length mismatch");
        }
    }

    private final int wordCount;
    private final int pageLongs;
    private final long pageBytes;
    private final boolean useLongNullMask;
    private final long nullPageBytes;
    private final int prefetchThreshold;

    private long[][] keyPages;
    private int allocatedKeyPages;
    private long keyPagesUsedBytes;

    private byte[][] nullBytePages;
    private long[][] nullLongPages;
    private int allocatedNullPages;
    private long nullPagesUsedBytes;
    private boolean seenNull;

    private SmallCore smallCore;
    private BigCore bigCore;

    /**
     * @param wordCount number of {@code long} words per key ({@code 1..MAX_WORDS})
     * @param useLongNullMask {@code false} for {@code byte} null masks ({@code <= 8} columns),
     *     {@code true} for {@code long} ({@code <= 64} columns)
     */
    FixedLongsSwissHash(PageCacheRecycler recycler, CircuitBreaker breaker, int wordCount, boolean useLongNullMask) {
        this(recycler, breaker, wordCount, useLongNullMask, PREFETCH_THRESHOLD);
    }

    FixedLongsSwissHash(PageCacheRecycler recycler, CircuitBreaker breaker, int wordCount, boolean useLongNullMask, int prefetchThreshold) {
        super(recycler, breaker, INITIAL_CAPACITY, SmallCore.FILL_FACTOR);
        if (wordCount < 1 || wordCount > MAX_WORDS) {
            throw new IllegalArgumentException("wordCount must be in [1, " + MAX_WORDS + "], got " + wordCount);
        }
        this.wordCount = wordCount;
        this.pageLongs = ENTRIES_PER_PAGE * wordCount;
        this.pageBytes = (long) pageLongs * Long.BYTES;
        this.useLongNullMask = useLongNullMask;
        this.nullPageBytes = (long) ENTRIES_PER_PAGE * (useLongNullMask ? Long.BYTES : Byte.BYTES);
        this.prefetchThreshold = prefetchThreshold;

        boolean success = false;
        try {
            final long outerBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + RamUsageEstimator.NUM_BYTES_OBJECT_REF;
            breaker.addEstimateBytesAndMaybeBreak(outerBytes, "FixedLongsSwissHash#keyPages");
            keyPagesUsedBytes += outerBytes;
            keyPages = new long[1][];
            breaker.addEstimateBytesAndMaybeBreak(pageBytes, "FixedLongsSwissHash#keyPage");
            keyPagesUsedBytes += pageBytes;
            keyPages[0] = new long[pageLongs];
            allocatedKeyPages = 1;
            smallCore = new SmallCore();
            success = true;
        } finally {
            if (success == false) {
                close();
            }
        }
    }

    /** Returns the number of {@code long} words packed per key ({@code 1..MAX_WORDS}). */
    public int wordCount() {
        return wordCount;
    }

    public boolean useLongNullMask() {
        return useLongNullMask;
    }

    /** Returns {@code true} once any key with a non-zero null mask has been inserted since creation or {@link #clear()}. */
    public boolean seenNull() {
        return seenNull;
    }

    /**
     * Computes a 64-bit hash for a 2-word key ({@code wordCount == 2} fast path).
     * When {@code nullMask == 0L}, the result matches the non-null hash so enabling null tracking never requires rehashing.
     */
    public static long hash64(long w0, long w1, long nullMask) {
        final long h = BitMixer.mix64((w0 ^ WORD_SEEDS[0]) * WORD_SEEDS[1] ^ w1);
        return nullMask == 0L ? h : BitMixer.mix64(h ^ nullMask);
    }

    /**
     * Computes a 64-bit hash for a {@code wordCount}-word key.
     * When {@code nullMask == 0L}, the result matches the non-null hash so enabling null tracking never requires rehashing.
     */
    public static long hash64(long[] key, int off, int wordCount, long nullMask) {
        long h = key[off] ^ WORD_SEEDS[0];
        if (wordCount == 2) {
            h = h * WORD_SEEDS[1] ^ key[off + 1];
        } else if (wordCount == 3) {
            h = (h * WORD_SEEDS[1] ^ key[off + 1]) * WORD_SEEDS[2] ^ key[off + 2];
        } else {
            for (int i = 1; i < wordCount; i++) {
                h = h * WORD_SEEDS[i] ^ key[off + i];
            }
        }
        h = BitMixer.mix64(h);
        return nullMask == 0L ? h : BitMixer.mix64(h ^ nullMask);
    }

    static byte control(long hash) {
        return (byte) (hash >>> (Long.SIZE - 7));
    }

    static int storedHash(long hash) {
        return (int) hash;
    }

    /**
     * Returns the partition index using bits that do not overlap with the lower 32 hash-slot bits or the top 7 control bits.
     */
    static int partition(long hash64) {
        return (int) (hash64 >>> Integer.SIZE) & PARTITION_MASK;
    }

    /** Returns {@code true} when this table is large enough that batch prefetching pays off. */
    public boolean shouldPrefetch() {
        return bigCore != null && nextGrowSize > prefetchThreshold;
    }

    /** Hints the CPU to prefetch the control and id slot for {@code hash}; only valid when {@link #shouldPrefetch()} is {@code true}. */
    public int prefetch(long hash) {
        assert bigCore != null;
        return bigCore.prefetch(hash);
    }

    /** Finds an entry id for a {@code wordCount}-word key, or {@code -1} if absent. */
    public int find(long[] key, int off, long nullMask) {
        if (nullMask != 0L && seenNull == false) {
            return -1;
        }
        final long hash = hash64(key, off, wordCount, nullMask);
        if (smallCore != null) {
            return smallCore.find(key, off, nullMask, hash);
        }
        return bigCore.find(key, off, nullMask, hash, control(hash));
    }

    /** Finds an entry id for a 2-word key ({@code wordCount == 2}), or {@code -1} if absent. */
    public int find2(long w0, long w1, long nullMask) {
        assert wordCount == 2 : wordCount;
        if (nullMask != 0L && seenNull == false) {
            return -1;
        }
        final long hash = hash64(w0, w1, nullMask);
        if (smallCore != null) {
            return smallCore.find2(w0, w1, nullMask, hash);
        }
        return bigCore.find2(w0, w1, nullMask, hash, control(hash));
    }

    /** Finds an entry id using a precomputed {@link #hash64(long[], int, int, long)}. */
    public int findWithHash(long[] key, int off, long nullMask, long hash) {
        if (nullMask != 0L && seenNull == false) {
            return -1;
        }
        if (smallCore != null) {
            return smallCore.find(key, off, nullMask, hash);
        }
        return bigCore.find(key, off, nullMask, hash, control(hash));
    }

    /**
     * Adds a {@code wordCount}-word key. Returns {@code id >= 0} for a new key, or {@code -1 - id} if already present.
     */
    public int add(long[] key, int off, long nullMask) {
        final long hash = hash64(key, off, wordCount, nullMask);
        return addWithHash(key, off, nullMask, hash);
    }

    /**
     * Adds a 2-word key ({@code wordCount == 2}). Returns {@code id >= 0} for a new key, or {@code -1 - id} if already present.
     */
    public int add2(long w0, long w1, long nullMask) {
        assert wordCount == 2 : wordCount;
        final long hash = hash64(w0, w1, nullMask);
        return addWithHash2(w0, w1, nullMask, hash);
    }

    /**
     * Adds a {@code wordCount}-word key using a precomputed {@link #hash64(long[], int, int, long)}.
     */
    public int addWithHash(long[] key, int off, long nullMask, long hash) {
        if (nullMask != 0L && seenNull == false) {
            enableNullTracking(size);
        }
        if (smallCore != null) {
            if (size < nextGrowSize) {
                return smallCore.add(key, off, nullMask, hash);
            }
            smallCore.transitionToBigCore(nextGrowSize);
        }
        if (size >= nextGrowSize) {
            assert size == nextGrowSize;
            bigCore.grow(size);
        }
        return bigCore.addImpl(key, off, nullMask, hash);
    }

    /**
     * Adds a 2-word key ({@code wordCount == 2}) using a precomputed {@link #hash64(long, long, long)}.
     */
    public int addWithHash2(long w0, long w1, long nullMask, long hash) {
        assert wordCount == 2 : wordCount;
        if (nullMask != 0L && seenNull == false) {
            enableNullTracking(size);
        }
        if (smallCore != null) {
            if (size < nextGrowSize) {
                return smallCore.add2(w0, w1, nullMask, hash);
            }
            smallCore.transitionToBigCore(nextGrowSize);
        }
        if (size >= nextGrowSize) {
            assert size == nextGrowSize;
            bigCore.grow(size);
        }
        return bigCore.addImpl2(w0, w1, nullMask, hash);
    }

    /**
     * Adds a batch of 2-word non-null keys ({@code wordCount == 2}) with prefetching when {@link #shouldPrefetch()} is true.
     * Writes group ordinals (non-negative ids) into {@code ids[0..length-1]}. Defers table growth and page allocation
     * until a genuinely new key is inserted so batches of existing keys never grow or trip the breaker.
     * <p>
     * If a {@link org.elasticsearch.common.breaker.CircuitBreakingException} or {@link IllegalArgumentException} is thrown
     * mid-batch, partial insertion is possible: {@code ids[0..k)} and their corresponding keys may already be inserted.
     */
    public void bulkAdd2(long[] w0s, long[] w1s, int[] ids, int length) {
        assert wordCount == 2 : wordCount;
        if (length <= 0) {
            return;
        }
        int offset = 0;
        if (smallCore != null) {
            while (offset < length && smallCore != null) {
                final long w0 = w0s[offset];
                final long w1 = w1s[offset];
                final long hash = hash64(w0, w1, 0L);
                if (size < nextGrowSize) {
                    final int id = smallCore.add2(w0, w1, 0L, hash);
                    ids[offset] = id >= 0 ? id : -1 - id;
                } else {
                    final int existing = smallCore.find2(w0, w1, 0L, hash);
                    if (existing >= 0) {
                        ids[offset] = existing;
                    } else {
                        smallCore.transitionToBigCore(nextGrowSize);
                        assert size < nextGrowSize;
                        final int id = bigCore.addImpl2(w0, w1, 0L, hash);
                        ids[offset] = id >= 0 ? id : -1 - id;
                    }
                }
                offset++;
            }
        }
        while (offset < length) {
            offset = bigCore.batchAdd2(w0s, w1s, ids, offset, length);
        }
    }

    /**
     * Adds a batch of {@code wordCount}-word keys (row-interleaved in {@code keys} starting at {@code 0})
     * with prefetching when {@link #shouldPrefetch()} is true. Writes non-negative group ids into {@code ids[0..length-1]}.
     * Defers table growth, null-tracking enablement, and page allocation until a genuinely new key is inserted.
     * <p>
     * If a {@link org.elasticsearch.common.breaker.CircuitBreakingException} or {@link IllegalArgumentException} is thrown
     * mid-batch, partial insertion is possible: {@code ids[0..k)} and their corresponding keys may already be inserted.
     */
    public void bulkAdd(long[] keys, long[] nullMasks, int[] ids, int length) {
        if (length <= 0) {
            return;
        }
        int offset = 0;
        if (smallCore != null) {
            while (offset < length && smallCore != null) {
                final int keyOff = offset * wordCount;
                final long nm = nullMasks == null ? 0L : nullMasks[offset];
                final long hash = hash64(keys, keyOff, wordCount, nm);
                if (nm != 0L && seenNull == false) {
                    if (size >= nextGrowSize) {
                        smallCore.transitionToBigCore(nextGrowSize);
                        assert size < nextGrowSize;
                        enableNullTracking(size);
                        final int id = bigCore.addImpl(keys, keyOff, nm, hash);
                        ids[offset] = id >= 0 ? id : -1 - id;
                    } else {
                        enableNullTracking(size);
                        final int id = smallCore.add(keys, keyOff, nm, hash);
                        ids[offset] = id >= 0 ? id : -1 - id;
                    }
                } else if (size < nextGrowSize) {
                    final int id = smallCore.add(keys, keyOff, nm, hash);
                    ids[offset] = id >= 0 ? id : -1 - id;
                } else {
                    final int existing = smallCore.find(keys, keyOff, nm, hash);
                    if (existing >= 0) {
                        ids[offset] = existing;
                    } else {
                        smallCore.transitionToBigCore(nextGrowSize);
                        assert size < nextGrowSize;
                        final int id = bigCore.addImpl(keys, keyOff, nm, hash);
                        ids[offset] = id >= 0 ? id : -1 - id;
                    }
                }
                offset++;
            }
        }
        while (offset < length) {
            offset = bigCore.batchAdd(keys, nullMasks, ids, offset, length);
        }
    }

    /** Copies the {@code wordCount} words for {@code id} into {@code dst[dstOff..dstOff+wordCount-1]}. */
    public void getKey(int id, long[] dst, int dstOff) {
        assert id >= 0 && id < size : id;
        final long[] page = keyPages[id >>> ENTRIES_PER_PAGE_SHIFT];
        final int off = (id & ENTRIES_PER_PAGE_MASK) * wordCount;
        if (wordCount == 2) {
            dst[dstOff] = page[off];
            dst[dstOff + 1] = page[off + 1];
        } else if (wordCount == 1) {
            dst[dstOff] = page[off];
        } else {
            System.arraycopy(page, off, dst, dstOff, wordCount);
        }
    }

    /** Returns the null bitmask for {@code id} ({@code 0L} if null tracking has not been enabled). */
    public long getNullMask(int id) {
        assert id >= 0 && id < size : id;
        if (seenNull == false) {
            return 0L;
        }
        final int pageIdx = id >>> ENTRIES_PER_PAGE_SHIFT;
        final int inPage = id & ENTRIES_PER_PAGE_MASK;
        return useLongNullMask ? nullLongPages[pageIdx][inPage] : Byte.toUnsignedLong(nullBytePages[pageIdx][inPage]);
    }

    /** Estimates the key and null-mask bytes that {@link #splitPartition} will allocate for the current entries. */
    public long estimatedBytesForPartitioning() {
        final long perKey = (long) wordCount * Long.BYTES + (seenNull ? (useLongNullMask ? Long.BYTES : Byte.BYTES) : 0L);
        return (long) size * perKey;
    }

    /** Pre-sizes key, null-mask (when enabled), and table storage to hold at least {@code minSize} distinct entries without growing. */
    public void ensureCapacity(int minSize) {
        if (minSize <= 0) {
            return;
        }
        if (minSize > MAX_SIZE) {
            throw new IllegalArgumentException("maximum hash size [" + MAX_SIZE + "] exceeded");
        }
        ensureKeyCapacity(minSize);
        if (seenNull) {
            ensureNullCapacity(minSize);
        }
        if (smallCore != null) {
            if (nextGrowSize < minSize) {
                smallCore.transitionToBigCore(minSize);
            }
        } else if (nextGrowSize < minSize) {
            bigCore.grow(minSize);
        }
    }

    /** Drops all entries and releases null-mask pages and extra key pages beyond the initial one. */
    public void clear() {
        size = 0;
        if (allocatedKeyPages > 1) {
            final long releasedPages = (long) (allocatedKeyPages - 1) * pageBytes;
            for (int p = 1; p < allocatedKeyPages; p++) {
                keyPages[p] = null;
            }
            allocatedKeyPages = 1;
            keyPagesUsedBytes -= releasedPages;
            breaker.addWithoutBreaking(-releasedPages);
        }
        if (keyPages.length > 1) {
            final long oldOuterBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) keyPages.length
                * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
            final long newOuterBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + RamUsageEstimator.NUM_BYTES_OBJECT_REF;
            keyPages = new long[][] { keyPages[0] };
            final long delta = oldOuterBytes - newOuterBytes;
            keyPagesUsedBytes -= delta;
            breaker.addWithoutBreaking(-delta);
        }
        if (nullPagesUsedBytes != 0) {
            breaker.addWithoutBreaking(-nullPagesUsedBytes);
            nullPagesUsedBytes = 0;
        }
        nullBytePages = null;
        nullLongPages = null;
        allocatedNullPages = 0;
        seenNull = false;
        if (smallCore != null) {
            smallCore.clear();
        } else {
            bigCore.clear();
        }
    }

    @Override
    public long ramBytesUsed() {
        final long coreBytes = smallCore != null ? smallCore.ramBytesUsed() : bigCore.ramBytesUsed();
        return BASE_RAM_BYTES_USED + keyPagesUsedBytes + nullPagesUsedBytes + coreBytes;
    }

    @Override
    public Status status() {
        return smallCore != null ? smallCore.status() : bigCore.status();
    }

    @Override
    public Itr iterator() {
        return new Itr() {
            @Override
            public boolean next() {
                return ++keyId < size;
            }

            @Override
            public int id() {
                return keyId;
            }
        };
    }

    @Override
    public void close() {
        Releasables.close(smallCore, bigCore);
        smallCore = null;
        bigCore = null;
        if (keyPagesUsedBytes != 0) {
            breaker.addWithoutBreaking(-keyPagesUsedBytes);
            keyPagesUsedBytes = 0;
        }
        keyPages = null;
        allocatedKeyPages = 0;
        if (nullPagesUsedBytes != 0) {
            breaker.addWithoutBreaking(-nullPagesUsedBytes);
            nullPagesUsedBytes = 0;
        }
        nullBytePages = null;
        nullLongPages = null;
        allocatedNullPages = 0;
        seenNull = false;
    }

    @Override
    public PartitionedHashKeys splitPartition(CircuitBreaker breaker, PartitionSplitter partitionSplitter) {
        final int totalKeys = size;
        if (totalKeys == 0) {
            return new FixedLongsPartitionedHashKeys(breaker, wordCount, useLongNullMask, false, new int[NUM_PARTITIONS]);
        }
        // Stream keyPages sequentially (zero temp arrays, zero random writes) to count per-partition sizes
        // and scatter keys directly into FixedLongsPartitionedHashKeys.
        final int[] counts = new int[NUM_PARTITIONS];
        if (seenNull == false && wordCount == 2) {
            int remaining = totalKeys;
            for (int pIdx = 0; remaining > 0; pIdx++) {
                final long[] page = keyPages[pIdx];
                final int n = Math.min(remaining, ENTRIES_PER_PAGE);
                for (int i = 0, off = 0; i < n; i++, off += 2) {
                    final long h64 = hash64(page[off], page[off + 1], 0L);
                    counts[partition(h64)]++;
                }
                remaining -= n;
            }
        } else {
            int remaining = totalKeys;
            for (int pIdx = 0; remaining > 0; pIdx++) {
                final long[] page = keyPages[pIdx];
                final int n = Math.min(remaining, ENTRIES_PER_PAGE);
                final byte[] nb = (seenNull && useLongNullMask == false) ? nullBytePages[pIdx] : null;
                final long[] nl = (seenNull && useLongNullMask) ? nullLongPages[pIdx] : null;
                for (int i = 0, off = 0; i < n; i++, off += wordCount) {
                    final long nm = nb != null ? Byte.toUnsignedLong(nb[i]) : (nl != null ? nl[i] : 0L);
                    final long h64 = hash64(page, off, wordCount, nm);
                    counts[partition(h64)]++;
                }
                remaining -= n;
            }
        }

        final FixedLongsPartitionedHashKeys part = new FixedLongsPartitionedHashKeys(breaker, wordCount, useLongNullMask, seenNull, counts);
        boolean success = false;
        try {
            final int[] batchCounts = new int[NUM_PARTITIONS];
            final int[] partitionOffsets = new int[NUM_PARTITIONS];
            final short[] shiftedIds = new short[NUM_PARTITIONS * PARTITION_WRITE_BATCH];
            int batchStart = 0;
            if (seenNull == false && wordCount == 2) {
                for (int id = 0; id < totalKeys; id++) {
                    final long[] page = keyPages[id >>> ENTRIES_PER_PAGE_SHIFT];
                    final int off = (id & ENTRIES_PER_PAGE_MASK) << 1;
                    final long h64 = hash64(page[off], page[off + 1], 0L);
                    final int p = partition(h64);
                    if (batchCounts[p] == PARTITION_WRITE_BATCH) {
                        part.scatterBatch(this, batchStart, shiftedIds, batchCounts, partitionOffsets);
                        partitionSplitter.split(batchStart, shiftedIds, id - batchStart, batchCounts, partitionOffsets);
                        for (int i = 0; i < NUM_PARTITIONS; i++) {
                            partitionOffsets[i] += batchCounts[i];
                            batchCounts[i] = 0;
                        }
                        batchStart = id;
                    }
                    final int rel = id - batchStart;
                    final int c = batchCounts[p]++;
                    shiftedIds[p * PARTITION_WRITE_BATCH + c] = (short) rel;
                }
            } else {
                for (int id = 0; id < totalKeys; id++) {
                    final int pIdx = id >>> ENTRIES_PER_PAGE_SHIFT;
                    final int inPage = id & ENTRIES_PER_PAGE_MASK;
                    final long nm = seenNull
                        ? (useLongNullMask ? nullLongPages[pIdx][inPage] : Byte.toUnsignedLong(nullBytePages[pIdx][inPage]))
                        : 0L;
                    final long h64 = hash64(keyPages[pIdx], inPage * wordCount, wordCount, nm);
                    final int p = partition(h64);
                    if (batchCounts[p] == PARTITION_WRITE_BATCH) {
                        part.scatterBatch(this, batchStart, shiftedIds, batchCounts, partitionOffsets);
                        partitionSplitter.split(batchStart, shiftedIds, id - batchStart, batchCounts, partitionOffsets);
                        for (int i = 0; i < NUM_PARTITIONS; i++) {
                            partitionOffsets[i] += batchCounts[i];
                            batchCounts[i] = 0;
                        }
                        batchStart = id;
                    }
                    final int rel = id - batchStart;
                    final int c = batchCounts[p]++;
                    shiftedIds[p * PARTITION_WRITE_BATCH + c] = (short) rel;
                }
            }
            if (batchStart < totalKeys) {
                part.scatterBatch(this, batchStart, shiftedIds, batchCounts, partitionOffsets);
                partitionSplitter.split(batchStart, shiftedIds, totalKeys - batchStart, batchCounts, partitionOffsets);
            }
            success = true;
            return part;
        } finally {
            if (success == false) {
                part.releaseAll(breaker);
            }
        }
    }

    /**
     * Reads one partition's keys written by {@link PartitionedHashKeys#writePartition}: an instance holding that
     * partition alone, charged to {@code breaker} as a split's keys are, which {@link #combinePartition} takes as any
     * other.
     */
    public static PartitionedHashKeys readPartitionKeys(StreamInput in, int partition, CircuitBreaker breaker) throws IOException {
        final int[] counts = new int[NUM_PARTITIONS];
        counts[partition] = in.readVInt();
        final int wordCount = in.readByte();
        final boolean useLongNullMask = in.readBoolean();
        final boolean hasNulls = in.readBoolean();
        final FixedLongsPartitionedHashKeys keys = new FixedLongsPartitionedHashKeys(breaker, wordCount, useLongNullMask, hasNulls, counts);
        boolean success = false;
        try {
            keys.readPartition(in, partition);
            success = true;
            return keys;
        } finally {
            if (success == false) {
                keys.releaseAll(breaker);
            }
        }
    }

    @Override
    public boolean combinePartition(PartitionedHashKeys keys, int partitionIndex, int[] resultIds) {
        final FixedLongsPartitionedHashKeys part = (FixedLongsPartitionedHashKeys) keys;
        final int count = part.keysInPartition(partitionIndex);
        if (count == 0) {
            return true;
        }
        final long[] partKeys = part.partitionKeys[partitionIndex];
        final byte[] partNullBytes = part.partitionNullBytes != null ? part.partitionNullBytes[partitionIndex] : null;
        final long[] partNullLongs = part.partitionNullLongs != null ? part.partitionNullLongs[partitionIndex] : null;

        final int preSize = size;
        final long needed = (long) preSize + count;
        if (needed > MAX_SIZE) {
            throw new IllegalArgumentException("maximum hash size [" + MAX_SIZE + "] exceeded");
        }
        ensureKeyCapacity(Math.toIntExact(needed));
        if (seenNull == false) {
            if (partNullBytes != null) {
                for (int i = 0; i < count; i++) {
                    if (partNullBytes[i] != 0) {
                        enableNullTracking(Math.toIntExact(needed));
                        break;
                    }
                }
            } else if (partNullLongs != null) {
                for (int i = 0; i < count; i++) {
                    if (partNullLongs[i] != 0L) {
                        enableNullTracking(Math.toIntExact(needed));
                        break;
                    }
                }
            }
        } else {
            ensureNullCapacity(Math.toIntExact(needed));
        }
        if (smallCore != null) {
            if (nextGrowSize < needed) {
                smallCore.transitionToBigCore(Math.toIntExact(needed));
            } else {
                for (int i = 0; i < count; i++) {
                    final long nm = partNullBytes != null
                        ? Byte.toUnsignedLong(partNullBytes[i])
                        : (partNullLongs != null ? partNullLongs[i] : 0L);
                    final long h64 = hash64(partKeys, i * wordCount, wordCount, nm);
                    final int id = smallCore.add(partKeys, i * wordCount, nm, h64);
                    resultIds[i] = id >= 0 ? id : -1 - id;
                }
                return size == preSize + count;
            }
        }
        if (nextGrowSize < needed) {
            bigCore.grow(Math.toIntExact(needed));
        }
        if (partNullBytes == null && partNullLongs == null && wordCount == 2) {
            return bigCore.mergeWithKeys2(partKeys, count, resultIds);
        }
        return bigCore.mergeWithKeys(partKeys, partNullBytes, partNullLongs, count, resultIds);
    }

    /** Package-private for tests asserting incremental page allocation tracking. */
    int allocatedKeyPages() {
        return allocatedKeyPages;
    }

    /** Package-private for tests asserting incremental null page allocation tracking. */
    int allocatedNullPages() {
        return allocatedNullPages;
    }

    /** Package-private for tests asserting breaker accounting of key pages. */
    long keyPagesUsedBytes() {
        return keyPagesUsedBytes;
    }

    /** Package-private for tests asserting breaker accounting of null-mask pages. */
    long nullPagesUsedBytes() {
        return nullPagesUsedBytes;
    }

    private void ensureKeyCapacity(int minEntries) {
        if (minEntries <= 0) {
            return;
        }
        final int pagesNeeded = ((minEntries - 1) >>> ENTRIES_PER_PAGE_SHIFT) + 1;
        if (pagesNeeded <= allocatedKeyPages) {
            assert keyPages[pagesNeeded - 1] != null;
            return;
        }
        if (pagesNeeded > keyPages.length) {
            final int oldLen = keyPages.length;
            final int newLen = ArrayUtil.oversize(pagesNeeded, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
            final long newOuterBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) newLen * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
            final long oldOuterBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) oldLen * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
            breaker.addEstimateBytesAndMaybeBreak(newOuterBytes, "FixedLongsSwissHash#keyPages");
            final long[][] newPages;
            try {
                newPages = Arrays.copyOf(keyPages, newLen);
            } catch (Throwable t) {
                breaker.addWithoutBreaking(-newOuterBytes);
                throw t;
            }
            keyPages = newPages;
            keyPagesUsedBytes += newOuterBytes - oldOuterBytes;
            breaker.addWithoutBreaking(-oldOuterBytes);
        }
        for (int p = allocatedKeyPages; p < pagesNeeded; p++) {
            assert keyPages[p] == null;
            breaker.addEstimateBytesAndMaybeBreak(pageBytes, "FixedLongsSwissHash#keyPage");
            final long[] page;
            try {
                page = new long[pageLongs];
            } catch (Throwable t) {
                breaker.addWithoutBreaking(-pageBytes);
                throw t;
            }
            keyPages[p] = page;
            keyPagesUsedBytes += pageBytes;
            allocatedKeyPages = p + 1;
        }
    }

    private void enableNullTracking(int minEntries) {
        if (seenNull) {
            ensureNullCapacity(minEntries);
            return;
        }
        ensureNullCapacity(Math.max(minEntries, 1));
        seenNull = true;
    }

    private void ensureNullCapacity(int minEntries) {
        if (minEntries <= 0) {
            return;
        }
        final int pagesNeeded = ((minEntries - 1) >>> ENTRIES_PER_PAGE_SHIFT) + 1;
        if (pagesNeeded <= allocatedNullPages) {
            assert (useLongNullMask ? nullLongPages[pagesNeeded - 1] : nullBytePages[pagesNeeded - 1]) != null;
            return;
        }
        if (useLongNullMask) {
            if (nullLongPages == null) {
                final long outerBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) pagesNeeded
                    * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
                breaker.addEstimateBytesAndMaybeBreak(outerBytes, "FixedLongsSwissHash#nullPages");
                try {
                    nullLongPages = new long[pagesNeeded][];
                } catch (Throwable t) {
                    breaker.addWithoutBreaking(-outerBytes);
                    throw t;
                }
                nullPagesUsedBytes += outerBytes;
            } else if (pagesNeeded > nullLongPages.length) {
                final int oldLen = nullLongPages.length;
                final int newLen = ArrayUtil.oversize(pagesNeeded, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
                final long newOuterBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) newLen
                    * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
                final long oldOuterBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) oldLen
                    * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
                breaker.addEstimateBytesAndMaybeBreak(newOuterBytes, "FixedLongsSwissHash#nullPages");
                final long[][] newPages;
                try {
                    newPages = Arrays.copyOf(nullLongPages, newLen);
                } catch (Throwable t) {
                    breaker.addWithoutBreaking(-newOuterBytes);
                    throw t;
                }
                nullLongPages = newPages;
                nullPagesUsedBytes += newOuterBytes - oldOuterBytes;
                breaker.addWithoutBreaking(-oldOuterBytes);
            }
            for (int p = allocatedNullPages; p < pagesNeeded; p++) {
                assert nullLongPages[p] == null;
                breaker.addEstimateBytesAndMaybeBreak(nullPageBytes, "FixedLongsSwissHash#nullPage");
                final long[] page;
                try {
                    page = new long[ENTRIES_PER_PAGE];
                } catch (Throwable t) {
                    breaker.addWithoutBreaking(-nullPageBytes);
                    throw t;
                }
                nullLongPages[p] = page;
                nullPagesUsedBytes += nullPageBytes;
                allocatedNullPages = p + 1;
            }
        } else {
            if (nullBytePages == null) {
                final long outerBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) pagesNeeded
                    * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
                breaker.addEstimateBytesAndMaybeBreak(outerBytes, "FixedLongsSwissHash#nullPages");
                try {
                    nullBytePages = new byte[pagesNeeded][];
                } catch (Throwable t) {
                    breaker.addWithoutBreaking(-outerBytes);
                    throw t;
                }
                nullPagesUsedBytes += outerBytes;
            } else if (pagesNeeded > nullBytePages.length) {
                final int oldLen = nullBytePages.length;
                final int newLen = ArrayUtil.oversize(pagesNeeded, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
                final long newOuterBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) newLen
                    * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
                final long oldOuterBytes = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) oldLen
                    * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
                breaker.addEstimateBytesAndMaybeBreak(newOuterBytes, "FixedLongsSwissHash#nullPages");
                final byte[][] newPages;
                try {
                    newPages = Arrays.copyOf(nullBytePages, newLen);
                } catch (Throwable t) {
                    breaker.addWithoutBreaking(-newOuterBytes);
                    throw t;
                }
                nullBytePages = newPages;
                nullPagesUsedBytes += newOuterBytes - oldOuterBytes;
                breaker.addWithoutBreaking(-oldOuterBytes);
            }
            for (int p = allocatedNullPages; p < pagesNeeded; p++) {
                assert nullBytePages[p] == null;
                breaker.addEstimateBytesAndMaybeBreak(nullPageBytes, "FixedLongsSwissHash#nullPage");
                final byte[] page;
                try {
                    page = new byte[ENTRIES_PER_PAGE];
                } catch (Throwable t) {
                    breaker.addWithoutBreaking(-nullPageBytes);
                    throw t;
                }
                nullBytePages[p] = page;
                nullPagesUsedBytes += nullPageBytes;
                allocatedNullPages = p + 1;
            }
        }
    }

    private void storeKey(int id, long[] key, int off, long nullMask) {
        final int pageIdx = id >>> ENTRIES_PER_PAGE_SHIFT;
        final int inPage = id & ENTRIES_PER_PAGE_MASK;
        final long[] page = keyPages[pageIdx];
        final int dstOff = inPage * wordCount;
        if (wordCount == 2) {
            page[dstOff] = key[off];
            page[dstOff + 1] = key[off + 1];
        } else if (wordCount == 3) {
            page[dstOff] = key[off];
            page[dstOff + 1] = key[off + 1];
            page[dstOff + 2] = key[off + 2];
        } else if (wordCount == 1) {
            page[dstOff] = key[off];
        } else {
            System.arraycopy(key, off, page, dstOff, wordCount);
        }
        if (seenNull) {
            if (useLongNullMask) {
                nullLongPages[pageIdx][inPage] = nullMask;
            } else {
                nullBytePages[pageIdx][inPage] = (byte) nullMask;
            }
        }
    }

    private void storeKey2(int id, long w0, long w1, long nullMask) {
        final int pageIdx = id >>> ENTRIES_PER_PAGE_SHIFT;
        final int inPage = id & ENTRIES_PER_PAGE_MASK;
        final long[] page = keyPages[pageIdx];
        final int dstOff = inPage << 1;
        page[dstOff] = w0;
        page[dstOff + 1] = w1;
        if (seenNull) {
            if (useLongNullMask) {
                nullLongPages[pageIdx][inPage] = nullMask;
            } else {
                nullBytePages[pageIdx][inPage] = (byte) nullMask;
            }
        }
    }

    private boolean equalKey(int id, long[] key, int off, long nullMask) {
        final int pageIdx = id >>> ENTRIES_PER_PAGE_SHIFT;
        final int inPage = id & ENTRIES_PER_PAGE_MASK;
        if (seenNull) {
            final long storedNull = useLongNullMask ? nullLongPages[pageIdx][inPage] : Byte.toUnsignedLong(nullBytePages[pageIdx][inPage]);
            if (storedNull != nullMask) {
                return false;
            }
        }
        final long[] page = keyPages[pageIdx];
        final int kOff = inPage * wordCount;
        if (wordCount == 2) {
            return page[kOff] == key[off] && page[kOff + 1] == key[off + 1];
        }
        if (wordCount == 3) {
            return page[kOff] == key[off] && page[kOff + 1] == key[off + 1] && page[kOff + 2] == key[off + 2];
        }
        if (wordCount == 1) {
            return page[kOff] == key[off];
        }
        for (int i = 0; i < wordCount; i++) {
            if (page[kOff + i] != key[off + i]) {
                return false;
            }
        }
        return true;
    }

    private boolean equalKey2(int id, long w0, long w1, long nullMask) {
        final int pageIdx = id >>> ENTRIES_PER_PAGE_SHIFT;
        final int inPage = id & ENTRIES_PER_PAGE_MASK;
        if (seenNull) {
            final long storedNull = useLongNullMask ? nullLongPages[pageIdx][inPage] : Byte.toUnsignedLong(nullBytePages[pageIdx][inPage]);
            if (storedNull != nullMask) {
                return false;
            }
        }
        final long[] page = keyPages[pageIdx];
        final int kOff = inPage << 1;
        return page[kOff] == w0 && page[kOff + 1] == w1;
    }

    private int growTracking() {
        final int oldCapacity = capacity;
        capacity = nextCapacity(capacity);
        growCount++;
        mask = capacity - 1;
        nextGrowSize = (int) (capacity * BigCore.FILL_FACTOR);
        return oldCapacity;
    }

    final class SmallCore extends Core implements Accountable {
        static final float FILL_FACTOR = 0.6F;
        static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(SmallCore.class);

        private final byte[] idPage;

        private SmallCore() {
            boolean success = false;
            try {
                idPage = grabPage();
                Arrays.fill(idPage, (byte) 0xff);
                success = true;
            } finally {
                if (success == false) {
                    close();
                }
            }
        }

        int find(long[] key, int off, long nullMask, long hash) {
            int slot = (int) hash & mask;
            for (;;) {
                final int id = (int) INT_HANDLE.get(idPage, slot * Integer.BYTES);
                if (id < 0) {
                    return -1;
                }
                if (equalKey(id, key, off, nullMask)) {
                    return id;
                }
                slot = (slot + 1) & mask;
            }
        }

        int find2(long w0, long w1, long nullMask, long hash) {
            int slot = (int) hash & mask;
            for (;;) {
                final int id = (int) INT_HANDLE.get(idPage, slot * Integer.BYTES);
                if (id < 0) {
                    return -1;
                }
                if (equalKey2(id, w0, w1, nullMask)) {
                    return id;
                }
                slot = (slot + 1) & mask;
            }
        }

        int add(long[] key, int off, long nullMask, long hash) {
            int slot = (int) hash & mask;
            for (;;) {
                final int idOff = slot * Integer.BYTES;
                final int currentId = (int) INT_HANDLE.get(idPage, idOff);
                if (currentId >= 0) {
                    if (equalKey(currentId, key, off, nullMask)) {
                        return -1 - currentId;
                    }
                    slot = (slot + 1) & mask;
                } else {
                    final int id = size;
                    ensureKeyCapacity(id + 1);
                    if (seenNull) {
                        ensureNullCapacity(id + 1);
                    }
                    storeKey(id, key, off, nullMask);
                    INT_HANDLE.set(idPage, idOff, id);
                    size = id + 1;
                    return id;
                }
            }
        }

        int add2(long w0, long w1, long nullMask, long hash) {
            int slot = (int) hash & mask;
            for (;;) {
                final int idOff = slot * Integer.BYTES;
                final int currentId = (int) INT_HANDLE.get(idPage, idOff);
                if (currentId >= 0) {
                    if (equalKey2(currentId, w0, w1, nullMask)) {
                        return -1 - currentId;
                    }
                    slot = (slot + 1) & mask;
                } else {
                    final int id = size;
                    ensureKeyCapacity(id + 1);
                    if (seenNull) {
                        ensureNullCapacity(id + 1);
                    }
                    storeKey2(id, w0, w1, nullMask);
                    INT_HANDLE.set(idPage, idOff, id);
                    size = id + 1;
                    return id;
                }
            }
        }

        void transitionToBigCore(int minSize) {
            final int oldCapacity = capacity;
            final int oldMask = mask;
            final int oldGrowCount = growCount;
            final int oldNextGrowSize = nextGrowSize;
            do {
                growTracking();
            } while (nextGrowSize < minSize);
            boolean committed = false;
            BigCore newBigCore = null;
            try {
                newBigCore = new BigCore();
                final long[] scratch = new long[wordCount];
                for (int id = 0; id < size; id++) {
                    getKey(id, scratch, 0);
                    final long nm = getNullMask(id);
                    final long h64 = hash64(scratch, 0, wordCount, nm);
                    newBigCore.insert(storedHash(h64), control(h64), id);
                }
                bigCore = newBigCore;
                smallCore = null;
                committed = true;
            } finally {
                if (committed) {
                    close();
                } else {
                    if (newBigCore != null) {
                        newBigCore.close();
                    }
                    capacity = oldCapacity;
                    mask = oldMask;
                    growCount = oldGrowCount;
                    nextGrowSize = oldNextGrowSize;
                }
            }
        }

        void clear() {
            Arrays.fill(idPage, (byte) 0xff);
        }

        @Override
        protected Status status() {
            return new SmallCoreStatus(growCount, capacity, size, nextGrowSize);
        }

        @Override
        protected Itr iterator() {
            return FixedLongsSwissHash.this.iterator();
        }

        @Override
        public long ramBytesUsed() {
            return BASE_RAM_BYTES_USED + RamUsageEstimator.sizeOf(idPage);
        }
    }

    final class BigCore extends Core implements Accountable {
        static final float FILL_FACTOR = 0.875F;
        static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(BigCore.class);

        private static final byte EMPTY = (byte) 0x80;
        private static final int GROWN_SENTINEL = Integer.MIN_VALUE;
        private static final int ID_AND_HASH = Integer.BYTES + Integer.BYTES;
        private static final int ID_PAGE_SHIFT = PAGE_SHIFT - 3;

        private static final VarHandle SINK_HANDLE;
        static {
            try {
                SINK_HANDLE = MethodHandles.lookup().findVarHandle(BigCore.class, "sinkHandle", long.class);
            } catch (Exception e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        private final byte[] controlData;
        private final byte[][] idPages;
        private int insertProbes;
        private long sinkHandle;

        private static final int CHUNK_SIZE = 128;
        private static final long BATCH_SCRATCH_BYTES = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) CHUNK_SIZE * Long.BYTES
            + RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) CHUNK_SIZE * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
        private final long[] batchHashes;
        private final byte[][] batchPageRefs;

        BigCore() {
            final int controlLength = capacity + BYTE_VECTOR_LANES;
            final long scratchAndControlBytes = controlLength + BATCH_SCRATCH_BYTES;
            breaker.addEstimateBytesAndMaybeBreak(scratchAndControlBytes, "FixedLongsSwissHash#controlData");
            toClose.add(() -> breaker.addWithoutBreaking(-scratchAndControlBytes));
            boolean success = false;
            try {
                batchHashes = new long[CHUNK_SIZE];
                batchPageRefs = new byte[CHUNK_SIZE][];
                controlData = new byte[controlLength];
                Arrays.fill(controlData, EMPTY);
                final int idPagesNeeded = pagesNeeded(capacity, ID_AND_HASH);
                idPages = new byte[idPagesNeeded][];
                for (int i = 0; i < idPagesNeeded; i++) {
                    idPages[i] = grabPage();
                }
                assert idPages[(int) (((long) mask * ID_AND_HASH) >> PAGE_SHIFT)] != null;
                success = true;
            } finally {
                if (success == false) {
                    close();
                }
            }
        }

        int prefetch(long hash) {
            final int group = (int) hash & mask;
            final long idOff = idOffset(group);
            return controlData[group] ^ idPages[(int) (idOff >> PAGE_SHIFT)][(int) (idOff & PAGE_MASK)];
        }

        int find(long[] key, int off, long nullMask, long hash, byte ctrl) {
            final int storedHash = storedHash(hash);
            int group = (int) hash & mask;
            for (;;) {
                final ByteVector vec = ByteVector.fromArray(BS, controlData, group);
                long matches = vec.eq(ctrl).toLong();
                while (matches != 0) {
                    final int checkSlot = (group + Long.numberOfTrailingZeros(matches)) & mask;
                    final long packed = idAndHash(checkSlot);
                    if ((int) packed == storedHash) {
                        final int id = (int) (packed >>> 32);
                        if (equalKey(id, key, off, nullMask)) {
                            return id;
                        }
                    }
                    matches &= matches - 1;
                }
                if (vec.eq(EMPTY).toLong() != 0) {
                    return -1;
                }
                group = (group + BYTE_VECTOR_LANES) & mask;
            }
        }

        int find2(long w0, long w1, long nullMask, long hash, byte ctrl) {
            final int storedHash = storedHash(hash);
            int group = (int) hash & mask;
            for (;;) {
                final ByteVector vec = ByteVector.fromArray(BS, controlData, group);
                long matches = vec.eq(ctrl).toLong();
                while (matches != 0) {
                    final int checkSlot = (group + Long.numberOfTrailingZeros(matches)) & mask;
                    final long packed = idAndHash(checkSlot);
                    if ((int) packed == storedHash) {
                        final int id = (int) (packed >>> 32);
                        if (equalKey2(id, w0, w1, nullMask)) {
                            return id;
                        }
                    }
                    matches &= matches - 1;
                }
                if (vec.eq(EMPTY).toLong() != 0) {
                    return -1;
                }
                group = (group + BYTE_VECTOR_LANES) & mask;
            }
        }

        int addImpl(long[] key, int off, long nullMask, long hash) {
            return addImpl(key, off, nullMask, hash, false, false, seenNull);
        }

        private int addImpl(long[] key, int off, long nullMask, long hash, boolean preSized, boolean deferGrow, boolean trackNulls) {
            final byte ctrl = control(hash);
            final int storedHash = storedHash(hash);
            int group = storedHash & mask;
            for (;;) {
                final ByteVector vec = ByteVector.fromArray(BS, controlData, group);
                long matches = vec.eq(ctrl).toLong();
                while (matches != 0) {
                    final int checkSlot = (group + Long.numberOfTrailingZeros(matches)) & mask;
                    final long packed = idAndHash(checkSlot);
                    if ((int) packed == storedHash) {
                        final int id = (int) (packed >>> 32);
                        if (equalKey(id, key, off, nullMask)) {
                            return -1 - id;
                        }
                    }
                    matches &= matches - 1;
                }
                final long empty = vec.eq(EMPTY).toLong();
                if (empty != 0) {
                    final int insertSlot = (group + Long.numberOfTrailingZeros(empty)) & mask;
                    final int id = size;
                    if (preSized == false) {
                        if (deferGrow) {
                            if (id >= MAX_SIZE) {
                                throw new IllegalArgumentException("maximum hash size [" + MAX_SIZE + "] exceeded");
                            }
                            if (id >= nextGrowSize) {
                                grow(id + 1);
                                return GROWN_SENTINEL;
                            }
                        }
                        ensureKeyCapacity(id + 1);
                        if (trackNulls) {
                            ensureNullCapacity(id + 1);
                        }
                    }
                    storeKey(id, key, off, nullMask);
                    final long packed = ((long) id << 32) | Integer.toUnsignedLong(storedHash);
                    final long idOff = idOffset(insertSlot);
                    LONG_HANDLE.set(idPages[(int) (idOff >> PAGE_SHIFT)], (int) (idOff & PAGE_MASK), packed);
                    insertAtSlot(insertSlot, ctrl);
                    size = id + 1;
                    return id;
                }
                group = (group + BYTE_VECTOR_LANES) & mask;
            }
        }

        int addImpl2(long w0, long w1, long nullMask, long hash) {
            return addImpl2(w0, w1, nullMask, hash, false, false, seenNull);
        }

        private int addImpl2(long w0, long w1, long nullMask, long hash, boolean preSized, boolean deferGrow, boolean trackNulls) {
            final byte ctrl = control(hash);
            final int storedHash = storedHash(hash);
            int group = storedHash & mask;
            for (;;) {
                final ByteVector vec = ByteVector.fromArray(BS, controlData, group);
                long matches = vec.eq(ctrl).toLong();
                while (matches != 0) {
                    final int checkSlot = (group + Long.numberOfTrailingZeros(matches)) & mask;
                    final long packed = idAndHash(checkSlot);
                    if ((int) packed == storedHash) {
                        final int id = (int) (packed >>> 32);
                        if (equalKey2(id, w0, w1, nullMask)) {
                            return -1 - id;
                        }
                    }
                    matches &= matches - 1;
                }
                final long empty = vec.eq(EMPTY).toLong();
                if (empty != 0) {
                    final int insertSlot = (group + Long.numberOfTrailingZeros(empty)) & mask;
                    final int id = size;
                    if (preSized == false) {
                        if (deferGrow) {
                            if (id >= MAX_SIZE) {
                                throw new IllegalArgumentException("maximum hash size [" + MAX_SIZE + "] exceeded");
                            }
                            if (id >= nextGrowSize) {
                                grow(id + 1);
                                return GROWN_SENTINEL;
                            }
                        }
                        ensureKeyCapacity(id + 1);
                        if (trackNulls) {
                            ensureNullCapacity(id + 1);
                        }
                    }
                    storeKey2(id, w0, w1, nullMask);
                    final long packed = ((long) id << 32) | Integer.toUnsignedLong(storedHash);
                    final long idOff = idOffset(insertSlot);
                    LONG_HANDLE.set(idPages[(int) (idOff >> PAGE_SHIFT)], (int) (idOff & PAGE_MASK), packed);
                    insertAtSlot(insertSlot, ctrl);
                    size = id + 1;
                    return id;
                }
                group = (group + BYTE_VECTOR_LANES) & mask;
            }
        }

        int batchAdd2(long[] w0s, long[] w1s, int[] ids, int startOffset, int length) {
            final boolean trackNulls = seenNull;
            int offset = startOffset;
            long dummy = 0;
            while (offset < length) {
                final int chunkSize = Math.min(length - offset, CHUNK_SIZE);
                for (int i = 0; i < chunkSize; i++) {
                    final int idx = offset + i;
                    final long h = hash64(w0s[idx], w1s[idx], 0L);
                    batchHashes[i] = h;
                    batchPageRefs[i] = idPages[((int) h & mask) >> ID_PAGE_SHIFT];
                }
                for (int i = 0; i < chunkSize; i++) {
                    final int group = (int) batchHashes[i] & mask;
                    dummy ^= controlData[group];
                    dummy ^= batchPageRefs[i][(int) (idOffset(group) & PAGE_MASK)];
                }
                final long needed = (long) size + chunkSize;
                final boolean preSized = needed <= nextGrowSize
                    && needed <= ((long) allocatedKeyPages << ENTRIES_PER_PAGE_SHIFT)
                    && (trackNulls == false || needed <= ((long) allocatedNullPages << ENTRIES_PER_PAGE_SHIFT));
                if (preSized) {
                    for (int i = 0; i < chunkSize; i++) {
                        final int idx = offset + i;
                        final int id = addImpl2(w0s[idx], w1s[idx], 0L, batchHashes[i], true, false, trackNulls);
                        ids[idx] = id >= 0 ? id : -1 - id;
                    }
                } else {
                    for (int i = 0; i < chunkSize; i++) {
                        final int idx = offset + i;
                        final int id = addImpl2(w0s[idx], w1s[idx], 0L, batchHashes[i], false, true, trackNulls);
                        if (id == GROWN_SENTINEL) {
                            SINK_HANDLE.setOpaque(this, dummy);
                            final int inserted = bigCore.addImpl2(w0s[idx], w1s[idx], 0L, batchHashes[i]);
                            ids[idx] = inserted >= 0 ? inserted : -1 - inserted;
                            return idx + 1;
                        }
                        ids[idx] = id >= 0 ? id : -1 - id;
                    }
                }
                offset += chunkSize;
            }
            SINK_HANDLE.setOpaque(this, dummy);
            return length;
        }

        int batchAdd(long[] keys, long[] nullMasks, int[] ids, int startOffset, int length) {
            boolean trackNulls = seenNull;
            int offset = startOffset;
            long dummy = 0;
            while (offset < length) {
                final int chunkSize = Math.min(length - offset, CHUNK_SIZE);
                for (int i = 0; i < chunkSize; i++) {
                    final int idx = offset + i;
                    final long nm = nullMasks == null ? 0L : nullMasks[idx];
                    final long h = hash64(keys, idx * wordCount, wordCount, nm);
                    batchHashes[i] = h;
                    batchPageRefs[i] = idPages[((int) h & mask) >> ID_PAGE_SHIFT];
                }
                for (int i = 0; i < chunkSize; i++) {
                    final int group = (int) batchHashes[i] & mask;
                    dummy ^= controlData[group];
                    dummy ^= batchPageRefs[i][(int) (idOffset(group) & PAGE_MASK)];
                }
                final long needed = (long) size + chunkSize;
                final boolean preSized = (nullMasks == null || trackNulls)
                    && needed <= nextGrowSize
                    && needed <= ((long) allocatedKeyPages << ENTRIES_PER_PAGE_SHIFT)
                    && (trackNulls == false || needed <= ((long) allocatedNullPages << ENTRIES_PER_PAGE_SHIFT));
                if (preSized) {
                    for (int i = 0; i < chunkSize; i++) {
                        final int idx = offset + i;
                        final long nm = nullMasks == null ? 0L : nullMasks[idx];
                        final int id = addImpl(keys, idx * wordCount, nm, batchHashes[i], true, false, trackNulls);
                        ids[idx] = id >= 0 ? id : -1 - id;
                    }
                } else {
                    for (int i = 0; i < chunkSize; i++) {
                        final int idx = offset + i;
                        final long nm = nullMasks == null ? 0L : nullMasks[idx];
                        if (nm != 0L && trackNulls == false) {
                            // A non-zero null mask cannot match any existing key while seenNull is false.
                            if (size >= MAX_SIZE) {
                                throw new IllegalArgumentException("maximum hash size [" + MAX_SIZE + "] exceeded");
                            }
                            if (size >= nextGrowSize) {
                                grow(size + 1);
                                SINK_HANDLE.setOpaque(this, dummy);
                                enableNullTracking(size + 1);
                                final int inserted = bigCore.addImpl(keys, idx * wordCount, nm, batchHashes[i]);
                                ids[idx] = inserted >= 0 ? inserted : -1 - inserted;
                                return idx + 1;
                            }
                            enableNullTracking(size + 1);
                            trackNulls = true;
                        }
                        final int id = addImpl(keys, idx * wordCount, nm, batchHashes[i], false, true, trackNulls);
                        if (id == GROWN_SENTINEL) {
                            SINK_HANDLE.setOpaque(this, dummy);
                            final int inserted = bigCore.addImpl(keys, idx * wordCount, nm, batchHashes[i]);
                            ids[idx] = inserted >= 0 ? inserted : -1 - inserted;
                            return idx + 1;
                        }
                        ids[idx] = id >= 0 ? id : -1 - id;
                    }
                }
                offset += chunkSize;
            }
            SINK_HANDLE.setOpaque(this, dummy);
            return length;
        }

        /**
         * Merges one 2-word non-null partition into this core. When {@code preSize == 0}, deduplication is
         * skipped because keys emitted by {@link #splitPartition} are distinct by construction.
         */
        boolean mergeWithKeys2(long[] partKeys, int len, int[] resultIds) {
            final int preSize = size;
            if (preSize == 0) {
                for (int i = 0; i < len; i++) {
                    final int off = i << 1;
                    final long w0 = partKeys[off];
                    final long w1 = partKeys[off + 1];
                    storeKey2(i, w0, w1, 0L);
                    final long h64 = hash64(w0, w1, 0L);
                    insert(storedHash(h64), control(h64), i);
                    resultIds[i] = i;
                }
                size = len;
                return true;
            }
            int offset = 0;
            long dummy = 0;
            while (offset < len) {
                final int chunkSize = Math.min(len - offset, CHUNK_SIZE);
                for (int i = 0; i < chunkSize; i++) {
                    final int off = (offset + i) << 1;
                    final long h = hash64(partKeys[off], partKeys[off + 1], 0L);
                    batchHashes[i] = h;
                    batchPageRefs[i] = idPages[((int) h & mask) >> ID_PAGE_SHIFT];
                }
                for (int i = 0; i < chunkSize; i++) {
                    final int group = (int) batchHashes[i] & mask;
                    dummy ^= controlData[group];
                    dummy ^= batchPageRefs[i][(int) (idOffset(group) & PAGE_MASK)];
                }
                for (int i = 0; i < chunkSize; i++) {
                    final int idx = offset + i;
                    final int off = idx << 1;
                    final int id = addImpl2(partKeys[off], partKeys[off + 1], 0L, batchHashes[i]);
                    resultIds[idx] = id >= 0 ? id : -1 - id;
                }
                offset += chunkSize;
            }
            SINK_HANDLE.setOpaque(this, dummy);
            return size == preSize + len;
        }

        /**
         * Merges one general partition into this core. When {@code preSize == 0}, deduplication is
         * skipped because keys emitted by {@link #splitPartition} are distinct by construction.
         */
        boolean mergeWithKeys(long[] partKeys, byte[] partNullBytes, long[] partNullLongs, int len, int[] resultIds) {
            final int preSize = size;
            if (preSize == 0) {
                for (int i = 0; i < len; i++) {
                    final int off = i * wordCount;
                    final long nm = partNullBytes != null
                        ? Byte.toUnsignedLong(partNullBytes[i])
                        : (partNullLongs != null ? partNullLongs[i] : 0L);
                    storeKey(i, partKeys, off, nm);
                    final long h64 = hash64(partKeys, off, wordCount, nm);
                    insert(storedHash(h64), control(h64), i);
                    resultIds[i] = i;
                }
                size = len;
                return true;
            }
            int offset = 0;
            long dummy = 0;
            while (offset < len) {
                final int chunkSize = Math.min(len - offset, CHUNK_SIZE);
                for (int i = 0; i < chunkSize; i++) {
                    final int idx = offset + i;
                    final long nm = partNullBytes != null
                        ? Byte.toUnsignedLong(partNullBytes[idx])
                        : (partNullLongs != null ? partNullLongs[idx] : 0L);
                    final long h = hash64(partKeys, idx * wordCount, wordCount, nm);
                    batchHashes[i] = h;
                    batchPageRefs[i] = idPages[((int) h & mask) >> ID_PAGE_SHIFT];
                }
                for (int i = 0; i < chunkSize; i++) {
                    final int group = (int) batchHashes[i] & mask;
                    dummy ^= controlData[group];
                    dummy ^= batchPageRefs[i][(int) (idOffset(group) & PAGE_MASK)];
                }
                for (int i = 0; i < chunkSize; i++) {
                    final int idx = offset + i;
                    final long nm = partNullBytes != null
                        ? Byte.toUnsignedLong(partNullBytes[idx])
                        : (partNullLongs != null ? partNullLongs[idx] : 0L);
                    final int id = addImpl(partKeys, idx * wordCount, nm, batchHashes[i]);
                    resultIds[idx] = id >= 0 ? id : -1 - id;
                }
                offset += chunkSize;
            }
            SINK_HANDLE.setOpaque(this, dummy);
            return size == preSize + len;
        }

        private void insertAtSlot(int insertSlot, byte ctrl) {
            controlData[insertSlot] = ctrl;
            if (insertSlot < BYTE_VECTOR_LANES) {
                controlData[insertSlot + capacity] = ctrl;
            }
        }

        private void insert(int hash32, byte ctrl, int id) {
            int group = hash32 & mask;
            for (;;) {
                for (int j = 0; j < BYTE_VECTOR_LANES; j++) {
                    if (controlData[group + j] == EMPTY) {
                        final int insertSlot = (group + j) & mask;
                        insertAtSlot(insertSlot, ctrl);
                        final long packed = ((long) id << 32) | Integer.toUnsignedLong(hash32);
                        final long idOff = idOffset(insertSlot);
                        LONG_HANDLE.set(idPages[(int) (idOff >> PAGE_SHIFT)], (int) (idOff & PAGE_MASK), packed);
                        return;
                    }
                }
                group = (group + BYTE_VECTOR_LANES) & mask;
                insertProbes++;
            }
        }

        void grow(int minSize) {
            final int oldCapacity = capacity;
            final int oldMask = mask;
            final int oldGrowCount = growCount;
            final int oldNextGrowSize = nextGrowSize;
            do {
                growTracking();
            } while (nextGrowSize < minSize);
            boolean committed = false;
            BigCore newBigCore = null;
            try {
                newBigCore = new BigCore();
                rehash(newBigCore);
                bigCore = newBigCore;
                committed = true;
            } finally {
                if (committed) {
                    close();
                } else {
                    if (newBigCore != null) {
                        newBigCore.close();
                    }
                    capacity = oldCapacity;
                    mask = oldMask;
                    growCount = oldGrowCount;
                    nextGrowSize = oldNextGrowSize;
                }
            }
        }

        private void rehash(BigCore newBigCore) {
            if (size == 0) {
                return;
            }
            for (int slot = 0; slot < controlData.length - BYTE_VECTOR_LANES; slot++) {
                final byte ctrl = controlData[slot];
                if (ctrl == EMPTY) {
                    continue;
                }
                final long packed = idAndHash(slot);
                newBigCore.insert((int) packed, ctrl, (int) (packed >>> 32));
            }
        }

        void clear() {
            Arrays.fill(controlData, EMPTY);
            insertProbes = 0;
        }

        private long idAndHash(int slot) {
            final long off = idOffset(slot);
            return (long) LONG_HANDLE.get(idPages[(int) (off >> PAGE_SHIFT)], (int) (off & PAGE_MASK));
        }

        private static long idOffset(int slot) {
            return (long) slot * ID_AND_HASH;
        }

        @Override
        protected Status status() {
            return new BigCoreStatus(growCount, capacity, size, nextGrowSize, insertProbes, keyPages.length, idPages.length);
        }

        @Override
        protected Itr iterator() {
            return FixedLongsSwissHash.this.iterator();
        }

        @Override
        public long ramBytesUsed() {
            long idBytes = 0;
            for (byte[] p : idPages) {
                idBytes += RamUsageEstimator.sizeOf(p);
            }
            return BASE_RAM_BYTES_USED + RamUsageEstimator.sizeOf(controlData) + RamUsageEstimator.sizeOf(batchHashes) + RamUsageEstimator
                .shallowSizeOf(batchPageRefs) + idBytes;
        }
    }

    static final class FixedLongsPartitionedHashKeys implements PartitionedHashKeys {
        private final int wordCount;
        private final boolean useLongNullMask;
        private final int[] partitionCounts;
        private final long[][] partitionKeys;
        private final byte[][] partitionNullBytes;
        private final long[][] partitionNullLongs;
        private final long[] partitionReservedBytes;

        FixedLongsPartitionedHashKeys(CircuitBreaker breaker, int wordCount, boolean useLongNullMask, boolean hasNulls, int[] counts) {
            this.wordCount = wordCount;
            this.useLongNullMask = useLongNullMask;
            this.partitionCounts = counts;
            this.partitionKeys = new long[NUM_PARTITIONS][];
            this.partitionNullBytes = (hasNulls && useLongNullMask == false) ? new byte[NUM_PARTITIONS][] : null;
            this.partitionNullLongs = (hasNulls && useLongNullMask) ? new long[NUM_PARTITIONS][] : null;
            this.partitionReservedBytes = new long[NUM_PARTITIONS];

            boolean success = false;
            try {
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    final int c = counts[p];
                    if (c == 0) {
                        continue;
                    }
                    final long nullBytes = hasNulls ? (long) c * (useLongNullMask ? Long.BYTES : Byte.BYTES) : 0L;
                    final long bytes = (long) c * ((long) wordCount * Long.BYTES) + nullBytes;
                    breaker.addEstimateBytesAndMaybeBreak(bytes, "FixedLongsSwissHash#partition");
                    partitionReservedBytes[p] = bytes;
                    partitionKeys[p] = new long[Math.multiplyExact(c, wordCount)];
                    if (partitionNullBytes != null) {
                        partitionNullBytes[p] = new byte[c];
                    } else if (partitionNullLongs != null) {
                        partitionNullLongs[p] = new long[c];
                    }
                }
                success = true;
            } finally {
                if (success == false) {
                    releaseAll(breaker);
                }
            }
        }

        void scatterBatch(FixedLongsSwissHash src, int idOffset, short[] shiftedIds, int[] batchCounts, int[] partitionOffsets) {
            final long[][] srcKeyPages = src.keyPages;
            final boolean hasNulls = src.seenNull;
            if (hasNulls == false && wordCount == 2) {
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    final int c = batchCounts[p];
                    if (c == 0) {
                        continue;
                    }
                    final int base = p * PARTITION_WRITE_BATCH;
                    final int dstBase = partitionOffsets[p];
                    final long[] dstKeys = partitionKeys[p];
                    for (int i = 0; i < c; i++) {
                        final int id = idOffset + (shiftedIds[base + i] & 0xFFFF);
                        final long[] page = srcKeyPages[id >>> ENTRIES_PER_PAGE_SHIFT];
                        final int srcOff = (id & ENTRIES_PER_PAGE_MASK) << 1;
                        final int dstOff = (dstBase + i) << 1;
                        dstKeys[dstOff] = page[srcOff];
                        dstKeys[dstOff + 1] = page[srcOff + 1];
                    }
                }
                return;
            }
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int c = batchCounts[p];
                if (c == 0) {
                    continue;
                }
                final int base = p * PARTITION_WRITE_BATCH;
                final int dstBase = partitionOffsets[p];
                final long[] dstKeys = partitionKeys[p];
                final byte[] dstNullBytes = partitionNullBytes != null ? partitionNullBytes[p] : null;
                final long[] dstNullLongs = partitionNullLongs != null ? partitionNullLongs[p] : null;
                for (int i = 0; i < c; i++) {
                    final int id = idOffset + (shiftedIds[base + i] & 0xFFFF);
                    final int pIdx = id >>> ENTRIES_PER_PAGE_SHIFT;
                    final int inPage = id & ENTRIES_PER_PAGE_MASK;
                    final long[] srcPage = srcKeyPages[pIdx];
                    final int srcOff = inPage * wordCount;
                    final int dstIdx = dstBase + i;
                    final int dstOff = dstIdx * wordCount;
                    if (wordCount == 3) {
                        dstKeys[dstOff] = srcPage[srcOff];
                        dstKeys[dstOff + 1] = srcPage[srcOff + 1];
                        dstKeys[dstOff + 2] = srcPage[srcOff + 2];
                    } else {
                        System.arraycopy(srcPage, srcOff, dstKeys, dstOff, wordCount);
                    }
                    if (hasNulls) {
                        final long nm = src.getNullMask(id);
                        if (dstNullBytes != null) {
                            dstNullBytes[dstIdx] = (byte) nm;
                        } else if (dstNullLongs != null) {
                            dstNullLongs[dstIdx] = nm;
                        }
                    }
                }
            }
        }

        @Override
        public int keysInPartition(int partition) {
            return partitionCounts[partition];
        }

        @Override
        public void writePartition(int partition, StreamOutput out) throws IOException {
            final int count = partitionCounts[partition];
            final long[] keys = partitionKeys[partition];
            final byte[] nullBytes = partitionNullBytes == null ? null : partitionNullBytes[partition];
            final long[] nullLongs = partitionNullLongs == null ? null : partitionNullLongs[partition];
            out.writeVInt(count);
            out.writeByte((byte) wordCount);
            out.writeBoolean(useLongNullMask);
            out.writeBoolean(nullBytes != null || nullLongs != null);
            for (int i = 0, words = count * wordCount; i < words; i++) {
                out.writeLong(keys[i]);
            }
            if (nullBytes != null) {
                out.writeBytes(nullBytes, 0, count);
            } else if (nullLongs != null) {
                for (int i = 0; i < count; i++) {
                    out.writeLong(nullLongs[i]);
                }
            }
        }

        /** Fills the one partition a restored instance holds, in the order {@link #writePartition} wrote it. */
        private void readPartition(StreamInput in, int partition) throws IOException {
            final int count = partitionCounts[partition];
            if (count == 0) {
                return;
            }
            final long[] keys = partitionKeys[partition];
            for (int i = 0; i < keys.length; i++) {
                keys[i] = in.readLong();
            }
            if (partitionNullBytes != null) {
                in.readBytes(partitionNullBytes[partition], 0, count);
            } else if (partitionNullLongs != null) {
                final long[] nullLongs = partitionNullLongs[partition];
                for (int i = 0; i < count; i++) {
                    nullLongs[i] = in.readLong();
                }
            }
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            final long bytes = partitionReservedBytes[partition];
            if (bytes != 0) {
                partitionReservedBytes[partition] = 0;
                partitionKeys[partition] = null;
                if (partitionNullBytes != null) {
                    partitionNullBytes[partition] = null;
                }
                if (partitionNullLongs != null) {
                    partitionNullLongs[partition] = null;
                }
                breaker.addWithoutBreaking(-bytes);
            }
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                releasePartition(breaker, p);
            }
        }
    }
}
