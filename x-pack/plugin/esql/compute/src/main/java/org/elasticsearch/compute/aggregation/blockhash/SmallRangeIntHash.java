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

/**
 * A {@link LongHashTable} that speculates that every key lies in {@code [0, range)}.
 * <p>
 *     While that holds the table is two plain {@code int} arrays: {@code idOf[key]} holds the id of a key plus one
 *     ({@code 0} meaning the key is unseen) and {@code keyOf[id]} holds the key of an id. A lookup is a range check and an
 *     array read, with no hashing, probing or key comparison. The two arrays cost {@code 8 * range} bytes, which for
 *     the default range is the same 32 KB that a fresh {@link LongSwissHash} reserves.
 * </p>
 * <p>
 *     The first key outside the range migrates the table to the hash that {@link HashImplFactory#newLongHash} builds.
 *     The existing keys are added to it in id order, so every id stays the same, and the arrays are released. The
 *     migration is one way: the table never returns to the arrays, not even after {@link #clear()}. Both tables are alive
 *     while migrating, so the memory briefly doubles.
 * </p>
 * Ids follow the contract of {@link LongHashTable}: they start at 0 and grow in the order that keys are first added.
 */
final class SmallRangeIntHash implements LongHashTable, Releasable {
    /**
     * The default exclusive upper bound of the keys that take the array path.
     */
    static final int DEFAULT_RANGE = 4096;

    private final BlockFactory blockFactory;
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

    SmallRangeIntHash(BlockFactory blockFactory) {
        this(blockFactory, DEFAULT_RANGE);
    }

    SmallRangeIntHash(BlockFactory blockFactory, int range) {
        if (range <= 0 || Integer.bitCount(range) != 1) {
            throw new IllegalArgumentException("range must be a positive power of two but was [" + range + "]");
        }
        this.blockFactory = blockFactory;
        this.range = range;
        this.outOfRangeMask = ~(long) (range - 1);
        this.arrayBytes = 2L * Integer.BYTES * range;
        blockFactory.breaker().addEstimateBytesAndMaybeBreak(arrayBytes, "SmallRangeIntHash");
        this.idOfPlusOne = new int[range];
        this.keyOf = new int[range];
    }

    @Override
    public long add(long key) {
        if (delegate != null) {
            return delegate.add(key);
        }
        if ((key & outOfRangeMask) != 0) {
            migrate();
            return delegate.add(key);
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
        if ((key & outOfRangeMask) != 0) {
            return -1;
        }
        return idOfPlusOne[(int) key] - 1;
    }

    @Override
    public long get(long id) {
        if (delegate != null) {
            return delegate.get(id);
        }
        return keyOf[Math.toIntExact(id)];
    }

    @Override
    public long size() {
        return delegate != null ? delegate.size() : size;
    }

    @Override
    public void clear() {
        if (delegate != null) {
            delegate.clear();
            return;
        }
        for (int id = 0; id < size; id++) {
            idOfPlusOne[keyOf[id]] = 0;
        }
        size = 0;
    }

    /**
     * Is the table still two arrays?
     */
    boolean isDirect() {
        return delegate == null;
    }

    /**
     * The Swiss hash that holds the keys, migrating to it first if the table still uses the arrays. Partitioning needs the Swiss
     * hash, and a table that has to be split is large enough that the arrays no longer matter.
     * @return the Swiss hash, or {@code null} if this process has no Swiss hash and fell back to the plain one
     */
    LongSwissHash forceSwiss() {
        if (delegate == null) {
            migrate();
        }
        return delegate instanceof LongSwissHash swiss ? swiss : null;
    }

    /**
     * The Swiss hash if the table already migrated to one, without forcing a migration.
     */
    LongSwissHash swissOrNull() {
        return delegate instanceof LongSwissHash swiss ? swiss : null;
    }

    private void migrate() {
        assert delegate == null;
        LongHashTable next = HashImplFactory.newLongHash(blockFactory);
        boolean success = false;
        try {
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
        idOfPlusOne = null;
        keyOf = null;
        blockFactory.breaker().addWithoutBreaking(-arrayBytes);
    }

    @Override
    public void close() {
        if (delegate != null) {
            delegate.close();
            delegate = null;
        } else if (idOfPlusOne != null) {
            idOfPlusOne = null;
            keyOf = null;
            blockFactory.breaker().addWithoutBreaking(-arrayBytes);
        }
    }

    /**
     * The exclusive upper bound of the keys that take the array path.
     */
    int range() {
        return range;
    }

    @Override
    public String toString() {
        return "SmallRangeIntHash{" + (delegate == null ? "direct, size=" + size + ", range=" + range : "migrated, " + delegate) + '}';
    }
}
