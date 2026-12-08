/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.common.util.LongHashTable;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.swisshash.LongSwissHash;

import java.util.Objects;
import java.util.function.Function;

/**
 * A {@link LongHashTable} that speculates that every key lies in {@code [0, range)}.
 * <p>
 *     While that holds the table is two plain {@code int} arrays: {@code idOf[key]} holds the id of a key plus one
 *     ({@code 0} meaning the key is unseen) and {@code keyOf[id]} holds the key of an id. A lookup is a range check and an
 *     array read, with no hashing, probing or key comparison. The two arrays cost {@code 8 * range} bytes, which for
 *     the default range is the same 32 KB that a fresh {@link LongSwissHash} reserves. They are allocated, and charged to the
 *     breaker, only when the first key in range arrives, so a table that is migrated before that, because it stays empty or
 *     because its first key is out of range, never pays for them. Zeroing 32 KB for every short-lived table is not free, while
 *     the Swiss hash takes its pages from a recycler.
 * </p>
 * <p>
 *     The first key outside the range migrates the table to the hash that {@link HashImplFactory#newLongHash} builds.
 *     The existing keys are added to it in id order, so every id stays the same, and the arrays are released. The
 *     migration is one way: the table never returns to the arrays, not even after {@link #clear()}. Both tables are alive
 *     while migrating, so the memory briefly doubles.
 * </p>
 * <p>
 *     Ids follow the contract of {@link LongHashTable}: they start at 0 and grow in the order that keys are first added.
 * </p>
 */
final class SmallRangeIntHash implements LongHashTable, Releasable {
    /**
     * The default exclusive upper bound of the keys that take the array path.
     */
    static final int DEFAULT_RANGE = 4096;

    private final BlockFactory blockFactory;
    private final Function<BlockFactory, LongHashTable> newDelegate;
    private final int range;
    /**
     * Mask of the bits that must be clear in a key for it to be in range. The range is a power of two so that the range check is
     * a single unsigned test that also rejects negative keys.
     */
    private final long outOfRangeMask;
    private final long arrayBytes;

    private int[] idOfPlusOne;
    private int[] keyOf;
    private int size;

    /**
     * The table that took over after the first key out of range. {@code null} while the arrays are in use.
     */
    private LongHashTable delegate;

    /**
     * The largest size that {@link #ensureCapacity} asked for while the table was still arrays. The delegate is pre-sized to it
     * when a key out of range makes it take over, so that the callers that pre-size once, up front, do not lose the hint.
     */
    private int pendingCapacity;

    private boolean closed;

    SmallRangeIntHash(BlockFactory blockFactory) {
        this(blockFactory, DEFAULT_RANGE);
    }

    SmallRangeIntHash(BlockFactory blockFactory, int range) {
        this(blockFactory, range, HashImplFactory::newLongHash);
    }

    /**
     * @param newDelegate builds the table that takes over after the first key out of range. Production code uses
     *                    {@link HashImplFactory#newLongHash}, which is the Swiss hash unless it is unavailable. Tests pass the plain
     *                    hash to cover that fallback, which the factory only picks once per JVM.
     */
    SmallRangeIntHash(BlockFactory blockFactory, int range, Function<BlockFactory, LongHashTable> newDelegate) {
        if (range <= 0 || Integer.bitCount(range) != 1) {
            throw new IllegalArgumentException("range must be a positive power of two but was [" + range + "]");
        }
        this.newDelegate = newDelegate;
        this.blockFactory = blockFactory;
        this.range = range;
        this.outOfRangeMask = ~(long) (range - 1);
        this.arrayBytes = 2L * Integer.BYTES * range;
    }

    /**
     * Allocates the two arrays when the first key in range arrives.
     */
    private void allocateArrays() {
        ensureOpen();
        blockFactory.breaker().addEstimateBytesAndMaybeBreak(arrayBytes, "SmallRangeIntHash");
        boolean success = false;
        try {
            idOfPlusOne = new int[range];
            keyOf = new int[range];
            success = true;
        } finally {
            if (success == false) {
                // The arrays were not allocated, so nothing will release the bytes
                idOfPlusOne = null;
                keyOf = null;
                blockFactory.breaker().addWithoutBreaking(-arrayBytes);
            }
        }
    }

    @Override
    public long add(long key) {
        if (delegate != null) {
            return delegate.add(key);
        }
        if ((key & outOfRangeMask) != 0) {
            migrate(true);
            return delegate.add(key);
        }
        if (idOfPlusOne == null) {
            // Only a table that has not allocated yet, or that was closed, gets here. The check lives in the slow path so that
            // the common case does not pay for it
            allocateArrays();
        }
        int slot = (int) key;
        int idPlusOne = idOfPlusOne[slot];
        if (idPlusOne != 0) {
            return -idPlusOne;
        }
        int id = size++;
        idOfPlusOne[slot] = id + 1;
        keyOf[id] = slot;
        return id;
    }

    @Override
    public long find(long key) {
        if (delegate != null) {
            return delegate.find(key);
        }
        if ((key & outOfRangeMask) != 0 || idOfPlusOne == null) {
            return -1;
        }
        return idOfPlusOne[(int) key] - 1;
    }

    @Override
    public long get(long id) {
        if (delegate != null) {
            return delegate.get(id);
        }
        // Only ids that were handed out are valid, like in the hashes that this table migrates to
        return keyOf[Objects.checkIndex(Math.toIntExact(id), size)];
    }

    @Override
    public long size() {
        return delegate != null ? delegate.size() : size;
    }

    @Override
    public void clear() {
        if (delegate != null) {
            delegate.clear();
            // A migration that was forced to split the keys did not apply the hint, as the table may be closed right after. Clearing
            // is the sign that the table takes more input, and it is empty now, so growing it is cheap
            if (pendingCapacity > 0 && delegate instanceof LongSwissHash swiss) {
                swiss.ensureCapacity(pendingCapacity);
            }
            return;
        }
        for (int id = 0; id < size; id++) {
            idOfPlusOne[keyOf[id]] = 0;
        }
        size = 0;
    }

    /**
     * Has the table not migrated yet, and is it still open? Its arrays are allocated only once the first key in range arrives.
     */
    boolean isDirect() {
        return delegate == null && closed == false;
    }

    /**
     * Grows the Swiss hash so that it can hold at least {@code minSize} entries without resizing. While the table is still arrays
     * this does not migrate, because pre-sizing is pointless for a table that may never need the Swiss hash. It remembers the size
     * and applies it when a key out of range migrates the table, or when a table that was migrated to split its keys is cleared.
     */
    void ensureCapacity(int minSize) {
        if (delegate instanceof LongSwissHash swiss) {
            swiss.ensureCapacity(minSize);
        } else if (delegate == null && closed == false) {
            pendingCapacity = Math.max(pendingCapacity, minSize);
        }
    }

    /**
     * The Swiss hash that holds the keys, migrating to it first if the table still uses the arrays. Partitioning needs the Swiss
     * hash, and a table that has to be split is large enough that the arrays no longer matter.
     * @return the Swiss hash, or {@code null} if this process has no Swiss hash and fell back to the plain one
     */
    LongSwissHash forceSwiss() {
        if (delegate == null) {
            // Only the keys that the table holds are read to split them, and it may be closed right after, so do not pre-size
            migrate(false);
        }
        return delegate instanceof LongSwissHash swiss ? swiss : null;
    }

    /**
     * The Swiss hash if the table already migrated to one, without forcing a migration.
     */
    LongSwissHash swissOrNull() {
        return delegate instanceof LongSwissHash swiss ? swiss : null;
    }

    /**
     * A closed table that never migrated has no arrays and no delegate. Using it must not allocate again: nothing would release
     * the arrays or the delegate.
     */
    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("[SmallRangeIntHash] is closed");
        }
    }

    /**
     * @param applyHint pre-size the delegate to the capacity that was asked for while the table was arrays. A key out of range
     *                  migrates because more input is coming, so it does. A migration that is forced to split the table does not.
     */
    private void migrate(boolean applyHint) {
        assert delegate == null;
        ensureOpen();
        LongHashTable next = newDelegate.apply(blockFactory);
        boolean success = false;
        try {
            if (applyHint && pendingCapacity > 0 && next instanceof LongSwissHash swiss) {
                swiss.ensureCapacity(pendingCapacity);
            }
            for (int id = 0; id < size; id++) {
                long added = next.add(keyOf[id]);
                assert added == id : "migration must keep ids stable but key [" + keyOf[id] + "] got [" + added + "] not [" + id + "]";
            }
            success = true;
        } finally {
            if (success == false) {
                next.close();
            }
        }
        delegate = next;
        releaseArrays();
    }

    /**
     * Drops the arrays and their breaker charge, if they were ever allocated.
     */
    private void releaseArrays() {
        if (idOfPlusOne != null) {
            idOfPlusOne = null;
            keyOf = null;
            blockFactory.breaker().addWithoutBreaking(-arrayBytes);
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        // Forget the delegate after closing it: a closed table must behave the same whether it migrated or not. It answers like an
        // empty one, and add() and forceSwiss() throw, rather than writing through to a delegate whose pages were already returned
        LongHashTable toClose = delegate;
        delegate = null;
        releaseArrays();
        size = 0;
        if (toClose != null) {
            toClose.close();
        }
    }

    @Override
    public String toString() {
        return "SmallRangeIntHash{" + (delegate == null ? "direct, size=" + size + ", range=" + range : "migrated, " + delegate) + '}';
    }
}
