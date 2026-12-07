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
 */
final class SplitThresholdSkip {

    private SplitThresholdSkip() {}

    static boolean dominated(ExternalSplit split, @Nullable DynamicThreshold threshold) {
        if (split == null || threshold == null || threshold.hasBound() == false) {
            return false;
        }
        if (split instanceof CoalescedSplit coalesced) {
            if (coalesced.children().isEmpty()) {
                return false;
            }
            for (ExternalSplit child : coalesced.children()) {
                if (dominated(child, threshold) == false) {
                    return false;
                }
            }
            return true;
        }
        if (statsDominated(split.splitStats(), threshold)) {
            return true;
        }
        return split instanceof FileSplit file && partitionDominated(file, threshold);
    }

    private static boolean statsDominated(@Nullable SplitStats stats, DynamicThreshold threshold) {
        if (stats == null) {
            return false;
        }
        String column = threshold.columnName();
        long nullCount = stats.columnNullCount(column);
        if (nullCount < 0) {
            return false;
        }
        Object min = stats.columnMin(column);
        Object max = stats.columnMax(column);
        if (min == null && max == null) {
            return threshold.dominatesNulls(nullCount);
        }
        if (min == null || max == null) {
            return false;
        }
        return rangeDominated(min, max, nullCount, threshold);
    }

    private static boolean partitionDominated(FileSplit split, DynamicThreshold threshold) {
        Object value = split.partitionValues().get(threshold.columnName());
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

    @Nullable
    private static Long toRawLong(Object value, ElementType elementType) {
        if (value == null) {
            return null;
        }
        return switch (elementType) {
            case LONG, INT -> value instanceof Number number ? number.longValue() : null;
            case BOOLEAN -> {
                if (value instanceof Boolean bool) {
                    yield bool ? 1L : 0L;
                }
                yield value instanceof Number number ? number.longValue() : null;
            }
            case DOUBLE -> value instanceof Number number ? NumericUtils.doubleToSortableLong(number.doubleValue()) : null;
            default -> null;
        };
    }
}
