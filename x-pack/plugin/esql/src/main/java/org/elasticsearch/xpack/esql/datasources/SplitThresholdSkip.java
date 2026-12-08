/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.SplitStats;

/**
 * Claim-time skip of splits whose min/max (or partition bound) cannot beat the live TopN
 * threshold. Evaluated when a split is claimed, not when it is appended, so a tightening
 * heap top can drop waiting work. Coalesced groups are skipped only when every child is
 * dominated. Ties are never skipped ({@link DynamicThreshold#dominates} is strict).
 * <p>
 * Partition values are checked before file stats: a Hive partition key lives on the path,
 * not in footer min/max. Missing stats for the sort column are not treated as all-null.
 */
final class SplitThresholdSkip {

    private SplitThresholdSkip() {}

    static boolean dominated(ExternalSplit split, @Nullable DynamicThreshold threshold) {
        return dominated(split, threshold, threshold == null ? null : threshold.columnName());
    }

    /**
     * {@code column} is the name stats and partition maps use. Readers see a physicalized
     * {@link DynamicThreshold#columnName()}; split stats stay logical, so a {@code path} rename
     * must look up the logical name.
     */
    static boolean dominated(ExternalSplit split, @Nullable DynamicThreshold threshold, @Nullable String column) {
        if (split == null || threshold == null || threshold.hasBound() == false || column == null) {
            return false;
        }
        if (split instanceof CoalescedSplit coalesced) {
            if (coalesced.children().isEmpty()) {
                return false;
            }
            for (ExternalSplit child : coalesced.children()) {
                if (dominated(child, threshold, column) == false) {
                    return false;
                }
            }
            return true;
        }
        if (split instanceof FileSplit file && partitionDominated(file, threshold, column)) {
            return true;
        }
        return statsDominated(split.splitStats(), threshold, column);
    }

    private static boolean statsDominated(@Nullable SplitStats stats, DynamicThreshold threshold, String column) {
        if (stats == null || stats.hasColumn(column) == false) {
            return false;
        }
        long nullCount = stats.columnNullCount(column);
        if (nullCount < 0) {
            return false;
        }
        Object min = stats.columnMin(column);
        Object max = stats.columnMax(column);
        if (min == null && max == null) {
            // All-null only when every row is a recorded null, not when min/max are unusable.
            return nullCount == stats.rowCount() && threshold.dominatesNulls(nullCount);
        }
        if (min == null || max == null) {
            return false;
        }
        return rangeDominated(min, max, nullCount, threshold);
    }

    private static boolean partitionDominated(FileSplit split, DynamicThreshold threshold, String column) {
        Object value = split.partitionValues().get(column);
        if (value == null) {
            return false;
        }
        return rangeDominated(value, value, 0L, threshold);
    }

    private static boolean rangeDominated(Object min, Object max, long nullCount, DynamicThreshold threshold) {
        if (threshold.elementType() == ElementType.BYTES_REF) {
            BytesRef minBytes = toBytesRef(min);
            BytesRef maxBytes = toBytesRef(max);
            return minBytes != null && maxBytes != null && threshold.dominates(minBytes, maxBytes, nullCount);
        }
        Long rawMin = toRawLong(min, threshold.elementType());
        Long rawMax = toRawLong(max, threshold.elementType());
        return rawMin != null && rawMax != null && threshold.dominates(rawMin, rawMax, nullCount);
    }

    @Nullable
    private static BytesRef toBytesRef(Object value) {
        if (value instanceof BytesRef bytes) {
            return bytes;
        }
        if (value instanceof String string) {
            return new BytesRef(string);
        }
        if (value instanceof byte[] bytes) {
            return new BytesRef(bytes);
        }
        return null;
    }

    /**
     * Encode a stats/partition value in the same raw space as {@link DynamicThreshold}. Fail closed
     * on a type mismatch so TIMESTAMP micros vs nanos, or DECIMAL vs DOUBLE, cannot skip a split.
     * {@link Double#NaN} is unusable as a bound.
     */
    @Nullable
    private static Long toRawLong(Object value, ElementType elementType) {
        if (value == null) {
            return null;
        }
        return switch (elementType) {
            case LONG -> {
                if (value instanceof Long number) {
                    yield number;
                }
                // Hive partition years are Integer against a LONG threshold.
                yield value instanceof Integer number ? number.longValue() : null;
            }
            case INT -> value instanceof Integer number ? number.longValue() : null;
            case BOOLEAN -> value instanceof Boolean bool ? (bool ? 1L : 0L) : null;
            case DOUBLE -> {
                if (value instanceof Double number && number.isNaN() == false) {
                    yield NumericUtils.doubleToSortableLong(number);
                }
                yield null;
            }
            default -> null;
        };
    }
}
