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

import java.util.Arrays;
import java.util.Collection;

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

    // column is the name stats and partition maps use. Readers see a physicalized
    // DynamicThreshold#columnName(); split stats stay logical, so a path rename must look up
    // the logical name.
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
        // Only the directional endpoint is needed: ascending checks min, descending checks max.
        // A poisoned opposite bound (e.g. exact ASCII min with an unsafe UTF-8 max) leaves the
        // safe directional bound usable for pruning.
        Object directional = threshold.ascending() ? min : max;
        if (directional == null) {
            return false;
        }
        return rangeDominated(directional, directional, nullCount, threshold);
    }

    private static boolean partitionDominated(FileSplit split, DynamicThreshold threshold, String column) {
        Object value = split.partitionValues().get(column);
        if (value == null) {
            return false;
        }
        if (threshold.elementType() == ElementType.BYTES_REF) {
            BytesRef bytes = toBytesRef(value);
            return bytes != null && threshold.dominatesExact(bytes);
        }
        return rangeDominated(value, value, 0L, threshold);
    }

    private static boolean rangeDominated(Object min, Object max, long nullCount, DynamicThreshold threshold) {
        if (threshold.elementType() == ElementType.BYTES_REF) {
            // SplitStats may hold bounds decoded via UTF-8 replacement (toStringUsingUTF8); if
            // either bound contains U+FFFD, the decoded bound may not preserve raw byte order.
            if (containsReplacementChar(min) || containsReplacementChar(max)) {
                return false;
            }
            BytesRef minBytes = toBytesRef(min);
            BytesRef maxBytes = toBytesRef(max);
            return minBytes != null && maxBytes != null && threshold.dominates(minBytes, maxBytes, nullCount);
        }
        Long rawMin = toRawLong(min, threshold.elementType());
        Long rawMax = toRawLong(max, threshold.elementType());
        return rawMin != null && rawMax != null && threshold.dominates(rawMin, rawMax, nullCount);
    }

    private static boolean containsReplacementChar(Object value) {
        return value instanceof String string && string.indexOf('\uFFFD') >= 0;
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

    // Encode a stats/partition value in the same raw space as DynamicThreshold. Fail closed on a
    // type mismatch so TIMESTAMP micros vs nanos, or DECIMAL vs DOUBLE, cannot skip a split.
    // Double.NaN is unusable as a bound.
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

    static SplitOrder bestFirstOrder(String column, ElementType elementType, boolean ascending, boolean nullsFirst) {
        if (column == null) {
            throw new IllegalArgumentException("column must not be null");
        }
        if (elementType == null) {
            throw new IllegalArgumentException("elementType must not be null");
        }
        return new SplitOrder(column, elementType, ascending, nullsFirst);
    }

    static final class SplitOrder {
        private final String column;
        private final ElementType elementType;
        private final boolean ascending;
        private final boolean nullsFirst;

        private SplitOrder(String column, ElementType elementType, boolean ascending, boolean nullsFirst) {
            this.column = column;
            this.elementType = elementType;
            this.ascending = ascending;
            this.nullsFirst = nullsFirst;
        }

        RankedSplit[] rankAndSort(Collection<? extends ExternalSplit> splits) {
            RankedSplit[] ranked = new RankedSplit[splits.size()];
            int i = 0;
            for (ExternalSplit split : splits) {
                ranked[i++] = rank(split);
            }
            if (ranked.length > 1) {
                Arrays.sort(ranked, this::compareRanked);
            }
            return ranked;
        }

        RankedSplit rank(ExternalSplit split) {
            return rankSplit(split, column, elementType, ascending, nullsFirst);
        }

        int compareRanked(RankedSplit a, RankedSplit b) {
            return a.compareTo(b, ascending);
        }
    }

    private static RankedSplit rankSplit(
        ExternalSplit split,
        String column,
        ElementType elementType,
        boolean ascending,
        boolean nullsFirst
    ) {
        if (split instanceof FileSplit file) {
            Object partVal = file.partitionValues().get(column);
            if (partVal != null) {
                RankedSplit ranked = tryRankFromExtremum(split, partVal, elementType, nullsFirst ? 1 : 0);
                return ranked != null ? ranked : unknownRank(split, nullsFirst);
            }
        }
        SplitStats stats = split == null ? null : split.splitStats();
        if (stats == null || stats.hasColumn(column) == false) {
            return unknownRank(split, nullsFirst);
        }
        long nullCount = stats.columnNullCount(column);
        Object min = stats.columnMin(column);
        Object max = stats.columnMax(column);
        Object extObj = ascending ? min : max;
        boolean allNull = min == null && max == null && nullCount >= 0 && nullCount == stats.rowCount() && stats.rowCount() > 0;
        if (nullsFirst) {
            if (nullCount > 0) {
                RankedSplit ranked = extObj == null ? null : tryRankFromExtremum(split, extObj, elementType, 0);
                return ranked != null ? ranked : new RankedSplit(split, 0, false, 0L, null);
            }
            RankedSplit ranked = extObj == null ? null : tryRankFromExtremum(split, extObj, elementType, 1);
            return ranked != null ? ranked : unknownRank(split, true);
        }
        if (extObj != null) {
            RankedSplit ranked = tryRankFromExtremum(split, extObj, elementType, 0);
            if (ranked != null) {
                return ranked;
            }
        }
        if (allNull) {
            return new RankedSplit(split, 2, false, 0L, null);
        }
        return unknownRank(split, false);
    }

    private static RankedSplit unknownRank(ExternalSplit split, boolean nullsFirst) {
        return new RankedSplit(split, nullsFirst ? 2 : 1, false, 0L, null);
    }

    @Nullable
    private static RankedSplit tryRankFromExtremum(ExternalSplit split, Object extObj, ElementType elementType, int bucket) {
        if (elementType == ElementType.BYTES_REF) {
            BytesRef bytes = toBytesRef(extObj);
            return bytes == null ? null : new RankedSplit(split, bucket, true, 0L, bytes);
        }
        Long raw = toRawLong(extObj, elementType);
        return raw == null ? null : new RankedSplit(split, bucket, true, raw, null);
    }

    // Priority buckets (lower = opened earlier):
    // nullsFirst=true: 0 = known nulls (nullCount > 0 or implicit all-null), 1 = known extremum, 2 = unknown stats
    // nullsFirst=false: 0 = known extremum, 1 = unknown stats, 2 = known all-null
    record RankedSplit(ExternalSplit split, int bucket, boolean hasExtremum, long numExtremum, @Nullable BytesRef bytesExtremum) {
        int compareTo(RankedSplit other, boolean ascending) {
            int cmp = Integer.compare(bucket, other.bucket);
            if (cmp != 0) {
                return cmp;
            }
            if (hasExtremum != other.hasExtremum) {
                return hasExtremum ? -1 : 1;
            }
            if (hasExtremum == false) {
                return 0;
            }
            if (bytesExtremum != null) {
                int c = bytesExtremum.compareTo(other.bytesExtremum);
                return ascending ? c : -c;
            }
            return ascending ? Long.compare(numExtremum, other.numExtremum) : Long.compare(other.numExtremum, numExtremum);
        }
    }
}
