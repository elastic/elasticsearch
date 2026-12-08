/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.DateFieldMapper;

import java.util.List;

/**
 * The competitive bound of a top N on its first sort key, shared by the operators of a data-node request across its batches
 * of shards. The rows behind the bound are part of the output, so a shard whose values of that key can't beat it can't add
 * to the top N, whatever its other keys.
 * <p>
 * Only the operators that sort on every key of the request's top N use it. Local optimization drops the keys that are
 * constant within a batch, such as a {@code constant_keyword}, but they still order the rows of different batches.
 * <p>
 * A top N pushed to Lucene offers the bottom of each full per-shard queue while it collects, and the last value of each
 * per-shard top N it emits. It skips the shards and segments that can't beat the bound. The rows of a full queue only get
 * better, so its bottom is a bound as soon as the queue is full. A top N that runs after the source keeps its
 * {@link SharedMinCompetitive} here for the whole request, so the sources of the later batches filter with it from the
 * start.
 */
public final class SharedSortBound implements Releasable {
    private final int sortKeys;

    private String field;
    private boolean ascending;
    private DateFieldMapper.Resolution resolution;
    private long value;
    private boolean offered;
    private boolean disabled;

    private String minCompetitiveField;
    private SharedMinCompetitive.Supplier minCompetitive;
    private SharedMinCompetitive heldMinCompetitive;

    /**
     * @param sortKeys the number of sort keys of the request's top N
     */
    public SharedSortBound(int sortKeys) {
        this.sortKeys = sortKeys;
    }

    /**
     * Whether an operator that sorts on {@code keys} sort keys shares this bound.
     */
    public boolean sharedWith(int keys) {
        return keys == sortKeys;
    }

    /**
     * Offers the first sort key, on {@code field}, of the last row of a full top N.
     */
    public synchronized void offer(String field, boolean ascending, DateFieldMapper.Resolution resolution, long value) {
        if (disabled) {
            return;
        }
        if (offered == false) {
            this.field = field;
            this.ascending = ascending;
            this.resolution = resolution;
            this.value = value;
            offered = true;
            return;
        }
        if (sameKey(field, ascending, resolution) == false) {
            // Values that don't compare with each other
            disabled = true;
            return;
        }
        this.value = ascending ? Math.min(this.value, value) : Math.max(this.value, value);
    }

    /**
     * Whether a shard whose values of {@code field} are within {@code [min, max]} can't beat the bound.
     */
    public synchronized boolean canSkip(String field, boolean ascending, DateFieldMapper.Resolution resolution, long min, long max) {
        if (disabled || offered == false || sameKey(field, ascending, resolution) == false) {
            return false;
        }
        return canSkip(ascending, min, max, value);
    }

    /** Checks a value range against a bound that has already been read. */
    static boolean canSkip(boolean ascending, long min, long max, long bound) {
        return ascending ? min > bound : max < bound;
    }

    /**
     * The bound on {@code field}, or {@code null} if there is none. Values equal to it can still be part of the top N.
     */
    @Nullable
    public synchronized Long bound(String field, boolean ascending, DateFieldMapper.Resolution resolution) {
        if (disabled || offered == false || sameKey(field, ascending, resolution) == false) {
            return null;
        }
        return value;
    }

    private boolean sameKey(String field, boolean ascending, DateFieldMapper.Resolution resolution) {
        return this.field.equals(field) && this.ascending == ascending && this.resolution == resolution;
    }

    /**
     * The {@link SharedMinCompetitive} of a top N on {@code field} with these keys, kept for the whole request, or
     * {@code null} if the request already has one for another key or the bound was invalidated.
     */
    @Nullable
    public synchronized SharedMinCompetitive.Supplier minCompetitive(
        String field,
        CircuitBreaker breaker,
        List<SharedMinCompetitive.KeyConfig> keys
    ) {
        if (disabled) {
            return null;
        }
        if (minCompetitive == null) {
            minCompetitiveField = field;
            minCompetitive = new SharedMinCompetitive.Supplier(breaker, keys);
            // Keeps the bound between batches, when no operator holds it
            heldMinCompetitive = minCompetitive.get();
        }
        return minCompetitiveField.equals(field) && minCompetitive.keyConfigs().equals(keys) ? minCompetitive : null;
    }

    /**
     * Stops sharing the bound, for instance because the rows behind it may never be delivered.
     */
    public synchronized void invalidate() {
        disabled = true;
    }

    @Override
    public synchronized void close() {
        Releasables.close(heldMinCompetitive);
        heldMinCompetitive = null;
    }
}
