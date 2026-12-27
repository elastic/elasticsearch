/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Releasables;

/**
 * Grouping state base class for "all first/last by long key" aggregators.
 * Extends {@link AbstractAllByKeyGroupingState} with a {@code long}-typed key array.
 */
public abstract class AbstractAllByLongGroupingState extends AbstractAllByKeyGroupingState {

    /**
     * The group-indexed keys
     */
    private LongArray keys;

    @SuppressWarnings("this-escape")
    protected AbstractAllByLongGroupingState(BigArrays bigArrays) {
        super(bigArrays);
        boolean success = false;
        try {
            keys = bigArrays.newLongArray(1, false);
            keys.set(0, -1L);
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(keys, super::close);
            }
        }
    }

    protected long key(int group) {
        return keys.get(group);
    }

    protected void key(int group, long value) {
        keys.set(group, value);
    }

    /**
     * Whether an incoming row replaces the current one under {@code LAST} rules: never observed,
     * a non-null key beating a null key, or a strictly greater key. Ties keep the row seen first.
     */
    public static boolean lastWins(boolean observed, boolean currentKeyPresent, long currentKey, boolean keyPresent, long key) {
        return observed == false || (keyPresent && (currentKeyPresent == false || key > currentKey));
    }

    /**
     * Whether an incoming row replaces the current one under {@code FIRST} rules: never observed,
     * a non-null key beating a null key, or a strictly smaller key. Ties keep the row seen first.
     */
    public static boolean firstWins(boolean observed, boolean currentKeyPresent, long currentKey, boolean keyPresent, long key) {
        return observed == false || (keyPresent && (currentKeyPresent == false || key < currentKey));
    }

    /** Whether an incoming row replaces the row kept for {@code group} under {@code LAST} rules. */
    protected final boolean lastReplacesGroup(int group, boolean keyPresent, long key) {
        return collected(group) == false || lastWins(true, nullKey(group) == false, key(group), keyPresent, key);
    }

    /** Whether an incoming row replaces the row kept for {@code group} under {@code FIRST} rules. */
    protected final boolean firstReplacesGroup(int group, boolean keyPresent, long key) {
        return collected(group) == false || firstWins(true, nullKey(group) == false, key(group), keyPresent, key);
    }

    /** Dominant sort key of a row for {@code LAST}: the greatest value at {@code position}. */
    public static long dominantLastKey(int position, LongBlock timestamps) {
        assert timestamps.isNull(position) == false : "The timestamp is null at this position";
        int lo = timestamps.getFirstValueIndex(position);
        int hi = lo + timestamps.getValueCount(position);
        long result = timestamps.getLong(lo++);
        for (int i = lo; i < hi; i++) {
            result = Math.max(result, timestamps.getLong(i));
        }
        return result;
    }

    /** Dominant sort key of a row for {@code FIRST}: the smallest value at {@code position}. */
    public static long dominantFirstKey(int position, LongBlock timestamps) {
        assert timestamps.isNull(position) == false : "The timestamp is null at this position";
        int lo = timestamps.getFirstValueIndex(position);
        int hi = lo + timestamps.getValueCount(position);
        long result = timestamps.getLong(lo++);
        for (int i = lo; i < hi; i++) {
            result = Math.min(result, timestamps.getLong(i));
        }
        return result;
    }

    @Override
    protected void grow(int group) {
        keys = bigArrays.grow(keys, group + 1);
    }

    @Override
    public void close() {
        Releasables.close(keys, super::close);
    }
}
