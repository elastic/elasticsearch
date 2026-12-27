/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.ReadConfigFingerprint;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.TypeWidening;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Serializes and deserializes {@link SourceStatistics} to/from a flat {@code Map<String, Object>}
 * using well-known keys. This allows statistics to flow through the opaque {@code sourceMetadata}
 * map in {@link org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec} without requiring
 * new fields or serialization format changes.
 */
public final class SourceStatisticsSerializer {

    /** Common prefix of every flat statistics key (row count, size, per-column stats, partial flag). */
    public static final String STATS_KEY_PREFIX = "_stats.";
    public static final String STATS_ROW_COUNT = "_stats.row_count";
    public static final String STATS_SIZE_BYTES = "_stats.size_bytes";
    /**
     * Per-file count of independently readable units (Parquet row groups, ORC stripes). Physical
     * file shape, not a dataset total: {@link #mergeStatistics} does not fold it.
     */
    public static final String STATS_READABLE_UNIT_COUNT = "_stats.readable_unit_count";
    /**
     * When set to {@code true} in sourceMetadata, indicates that the statistics are derived
     * from a single anchor file in a multi-file glob query ({@code FIRST_FILE_WINS} schema
     * resolution) and do not represent the full dataset. This flag is set by
     * {@code ExternalSourceResolver.markStatsAsPartial} when a glob matches more than one file.
     * <p>
     * The aggregate pushdown rule ({@code PushStatsToExternalSource}) checks this flag
     * via {@code SplitStats.resolveEffectiveStats} and bails out when set. Note that once
     * per-split statistics are available (populated during split discovery), the merged
     * per-split stats take precedence and this flag is not consulted.
     */
    public static final String STATS_PARTIAL = "_stats.partial";
    /** Number of files matched by the glob pattern; useful for observability and debugging. */
    public static final String STATS_FILE_COUNT = "_stats.file_count";
    public static final String STATS_COL_PREFIX = "_stats.columns.";
    /**
     * Names of the Hive-partition (path-derived) columns, stamped here at resolution so the DATA-NODE fold can
     * recognize them: the coordinator-only {@code FileList} (which carries {@link PartitionMetadata}) deserializes
     * to {@code UNRESOLVED} on a remote node, but {@code sourceMetadata} travels with the serialized relation. A
     * partition column is absent from every file's column stats, so without this signal a data-node
     * {@code COUNT(partition_col)} would serve {@code rowCount - rowCount = 0}. Deliberately NOT under the
     * {@code _stats.} prefix so the FirstFileWins / union-by-name stat merges preserve it. Value: {@code List<String>}.
     */
    public static final String PARTITION_COLUMNS_KEY = "_partition.columns";
    /**
     * Names of columns that are physically multivalued / list-backed in at least one file of the
     * source (e.g., Parquet {@code LIST<primitive>} or {@code REPEATED} leaves). Stamped at
     * metadata resolution and propagated across {@code union_by_name}, declared {@code path}
     * renames, and {@code strict} read configurations so filter pushdown can keep single-value
     * predicates on these columns at {@code RECHECK} instead of promoting them to {@code YES}
     * and dropping {@code FilterExec} (which emits the standard ES|QL multi-value warning).
     * Deliberately NOT under {@code _stats.} so stat strips/merges preserve it. Value: {@code List<String>}.
     */
    public static final String MULTIVALUED_COLUMNS_KEY = "_multivalued.columns";
    // Package-private: consumed by the *Key helpers here and by SplitStats.of/toMap (the round-trip between the
    // flat keys and the compact model), all within this package.
    static final String NULL_COUNT_SUFFIX = ".null_count";
    static final String VALUE_COUNT_SUFFIX = ".value_count";
    static final String MIN_SUFFIX = ".min";
    static final String MAX_SUFFIX = ".max";
    static final String SIZE_BYTES_SUFFIX = ".size_bytes";
    // Per-statistic unservability markers. A marker is a PRESENT key (not an absent one): it forces the
    // matching extremum to safe-miss at serve AND, because it is present and OR-folds across contributions,
    // a sibling's finite extremum cannot refill a dropped one at the next fold level. This replaces the
    // blunt "drop the whole column" taint -- COUNT-family (null_count/value_count) survives an extremum taint.
    static final String MIN_UNSERVABLE_SUFFIX = ".min_unservable";
    static final String MAX_UNSERVABLE_SUFFIX = ".max_unservable";

    private SourceStatisticsSerializer() {}

    /**
     * The names of the Hive-partition (path-derived) columns for a source, read from the serialized
     * {@link #PARTITION_COLUMNS_KEY} stamp in {@code sourceMetadata}. This is the ONE node-safe channel for
     * partition identity: the {@code FileList} that carries {@code PartitionMetadata} is coordinator-only and
     * deserializes to {@code UNRESOLVED} on a data node, so any consumer that reads partition names off the
     * fileList sees an empty set there. Every node-agnostic consumer reads partition identity through this
     * method (usually via the {@code partitionColumnNames()} accessor on {@code ExternalSourceExec} /
     * {@code ExternalRelation}), never off the fileList. Returns an empty set when the source is not
     * partitioned, and otherwise preserves the stamped order (the partition nesting, e.g. {@code region} then
     * {@code tier}).
     * <p>
     * Deliberately a {@link LinkedHashSet} rather than {@code Set.copyOf}: no consumer reads this set by
     * iteration today (they all use {@code contains} / {@code isEmpty}), but {@code Set.copyOf} randomizes
     * iteration order <em>per JVM</em>, so a coordinator and a data node would order it differently. The day
     * these names surface anywhere user-visible — an error message, a plan string, debug output — that would be
     * nondeterministic and divergent across nodes. Ordering a handful of strings once per plan costs nothing and
     * removes the failure mode.
     */
    @SuppressWarnings("unchecked")
    public static Set<String> partitionColumnNames(Map<String, Object> sourceMetadata) {
        if (sourceMetadata == null) {
            return Set.of();
        }
        Object names = sourceMetadata.get(PARTITION_COLUMNS_KEY);
        if (names instanceof Collection<?> collection) {
            // The stamp is written as List.copyOf(names), which rejects nulls, so the copy cannot NPE here.
            return Collections.unmodifiableSet(new LinkedHashSet<>((Collection<String>) collection));
        }
        return Set.of();
    }

    /**
     * Returns the names of physically multivalued / list-backed columns stamped under
     * {@link #MULTIVALUED_COLUMNS_KEY} in {@code sourceMetadata}, preserving iteration order.
     */
    @SuppressWarnings("unchecked")
    public static Set<String> multivaluedColumnNames(@Nullable Map<String, Object> sourceMetadata) {
        if (sourceMetadata == null) {
            return Set.of();
        }
        Object names = sourceMetadata.get(MULTIVALUED_COLUMNS_KEY);
        if (names instanceof Collection<?> collection) {
            return Collections.unmodifiableSet(new LinkedHashSet<>((Collection<String>) collection));
        }
        return Set.of();
    }

    /**
     * Returns a copy of {@code sourceMetadata} stamped with {@link #MULTIVALUED_COLUMNS_KEY} when
     * {@code multivaluedColumns} is non-empty, or {@code sourceMetadata} unchanged when empty.
     */
    public static Map<String, Object> stampMultivaluedColumns(
        @Nullable Map<String, Object> sourceMetadata,
        Collection<String> multivaluedColumns
    ) {
        if (multivaluedColumns == null || multivaluedColumns.isEmpty()) {
            return sourceMetadata != null ? sourceMetadata : Map.of();
        }
        Map<String, Object> out = sourceMetadata != null ? new HashMap<>(sourceMetadata) : new HashMap<>();
        out.put(MULTIVALUED_COLUMNS_KEY, List.copyOf(new LinkedHashSet<>(multivaluedColumns)));
        return Map.copyOf(out);
    }

    /**
     * Translates any physical names inside {@link #MULTIVALUED_COLUMNS_KEY} to their logical names
     * using {@code physicalToLogical}, preserving order and deduplicating.
     */
    public static Set<String> rekeyMultivaluedColumns(
        @Nullable Collection<String> multivaluedColumns,
        @Nullable Map<String, String> physicalToLogical
    ) {
        if (multivaluedColumns == null || multivaluedColumns.isEmpty()) {
            return Set.of();
        }
        LinkedHashSet<String> rekeyed = new LinkedHashSet<>(multivaluedColumns.size());
        Map<String, String> moves = physicalToLogical == null ? Map.of() : physicalToLogical;
        for (String col : multivaluedColumns) {
            rekeyed.add(moves.getOrDefault(col, col));
        }
        return Collections.unmodifiableSet(rekeyed);
    }

    /**
     * Merges statistics entries into a new map that includes both the original sourceMetadata
     * entries and the serialized statistics. Returns the original map if statistics are absent.
     */
    public static Map<String, Object> embedStatistics(Map<String, Object> sourceMetadata, SourceStatistics statistics) {
        if (statistics == null) {
            return sourceMetadata;
        }
        Map<String, Object> result = new HashMap<>(sourceMetadata);
        statistics.rowCount().ifPresent(rc -> result.put(STATS_ROW_COUNT, rc));
        statistics.sizeInBytes().ifPresent(sb -> result.put(STATS_SIZE_BYTES, sb));
        statistics.readableUnitCount().ifPresent(uc -> result.put(STATS_READABLE_UNIT_COUNT, uc));
        statistics.columnStatistics().ifPresent(cols -> {
            for (Map.Entry<String, SourceStatistics.ColumnStatistics> entry : cols.entrySet()) {
                String prefix = STATS_COL_PREFIX + entry.getKey();
                SourceStatistics.ColumnStatistics cs = entry.getValue();
                cs.nullCount().ifPresent(nc -> result.put(prefix + NULL_COUNT_SUFFIX, nc));
                cs.valueCount().ifPresent(vc -> result.put(prefix + VALUE_COUNT_SUFFIX, vc));
                cs.minValue().ifPresent(mv -> result.put(prefix + MIN_SUFFIX, mv));
                cs.maxValue().ifPresent(mv -> result.put(prefix + MAX_SUFFIX, mv));
                cs.sizeInBytes().ifPresent(sb -> result.put(prefix + SIZE_BYTES_SUFFIX, sb));
            }
        });
        return result;
    }

    /**
     * Typed statistics from {@code meta.statistics()}, or the same harvest reconstructed from the
     * flat {@code _stats.*} keys on {@code sourceMetadata()} when the typed view was not forwarded
     * (a schema-cache hit). Null when neither channel carries a row count.
     */
    @Nullable
    public static SourceStatistics fromSource(@Nullable SourceMetadata meta) {
        if (meta == null) {
            return null;
        }
        return meta.statistics().orElseGet(() -> extractStatistics(meta.sourceMetadata()).orElse(null));
    }

    /**
     * Extracts statistics from the sourceMetadata map. Returns empty if no statistics keys are present.
     */
    public static Optional<SourceStatistics> extractStatistics(Map<String, Object> sourceMetadata) {
        if (sourceMetadata == null || sourceMetadata.containsKey(STATS_ROW_COUNT) == false) {
            return Optional.empty();
        }

        return Optional.of(new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return toOptionalLong(asBoxedLong(sourceMetadata.get(STATS_ROW_COUNT)));
            }

            @Override
            public OptionalLong sizeInBytes() {
                return toOptionalLong(asBoxedLong(sourceMetadata.get(STATS_SIZE_BYTES)));
            }

            @Override
            public OptionalLong readableUnitCount() {
                return toOptionalLong(asBoxedLong(sourceMetadata.get(STATS_READABLE_UNIT_COUNT)));
            }

            @Override
            public Optional<Map<String, ColumnStatistics>> columnStatistics() {
                Map<String, ColumnStatistics> cols = new HashMap<>();
                for (String key : sourceMetadata.keySet()) {
                    if (key.startsWith(STATS_COL_PREFIX) == false) {
                        continue;
                    }
                    String rest = key.substring(STATS_COL_PREFIX.length());
                    int dotIdx = rest.lastIndexOf('.');
                    if (dotIdx <= 0) {
                        continue;
                    }
                    String colName = rest.substring(0, dotIdx);
                    cols.computeIfAbsent(colName, n -> new DeserializedColumnStatistics(sourceMetadata, n));
                }
                return cols.isEmpty() ? Optional.empty() : Optional.of(cols);
            }
        });
    }

    /**
     * Extracts the row count directly from the sourceMetadata map.
     * Returns {@code null} if the metadata is null or the row count is absent/non-numeric.
     */
    @Nullable
    public static Long extractRowCount(Map<String, Object> sourceMetadata) {
        return sourceMetadata != null ? asBoxedLong(sourceMetadata.get(STATS_ROW_COUNT)) : null;
    }

    /**
     * Extracts the null count for a specific column directly from the sourceMetadata map.
     * Returns {@code null} if the metadata is null or the null count is absent/non-numeric.
     */
    @Nullable
    public static Long extractColumnNullCount(Map<String, Object> sourceMetadata, String columnName) {
        return sourceMetadata != null ? asBoxedLong(sourceMetadata.get(columnNullCountKey(columnName))) : null;
    }

    /**
     * Extracts the value count (count of non-null values) for a specific column directly from the
     * sourceMetadata map. Returns {@code null} if the metadata is null or the value count is
     * absent/non-numeric.
     */
    @Nullable
    public static Long extractColumnValueCount(Map<String, Object> sourceMetadata, String columnName) {
        return sourceMetadata != null ? asBoxedLong(sourceMetadata.get(columnValueCountKey(columnName))) : null;
    }

    /**
     * Extracts the min value for a specific column directly from the sourceMetadata map.
     * Returns {@code null} if the metadata is null or the min is absent.
     */
    @Nullable
    public static Object extractColumnMin(Map<String, Object> sourceMetadata, String columnName) {
        return sourceMetadata != null ? sourceMetadata.get(columnMinKey(columnName)) : null;
    }

    /**
     * Extracts the max value for a specific column directly from the sourceMetadata map.
     * Returns {@code null} if the metadata is null or the max is absent.
     */
    @Nullable
    public static Object extractColumnMax(Map<String, Object> sourceMetadata, String columnName) {
        return sourceMetadata != null ? sourceMetadata.get(columnMaxKey(columnName)) : null;
    }

    /** Returns the flat key used for a column's null count statistic. */
    public static String columnNullCountKey(String columnName) {
        return STATS_COL_PREFIX + columnName + NULL_COUNT_SUFFIX;
    }

    /** Returns the flat key used for a column's value count (non-null values) statistic. */
    public static String columnValueCountKey(String columnName) {
        return STATS_COL_PREFIX + columnName + VALUE_COUNT_SUFFIX;
    }

    /** Returns the flat key used for a column's min statistic. */
    public static String columnMinKey(String columnName) {
        return STATS_COL_PREFIX + columnName + MIN_SUFFIX;
    }

    /** Returns the flat key used for a column's max statistic. */
    public static String columnMaxKey(String columnName) {
        return STATS_COL_PREFIX + columnName + MAX_SUFFIX;
    }

    /** Returns the flat key used for a column's size in bytes statistic. */
    public static String columnSizeBytesKey(String columnName) {
        return STATS_COL_PREFIX + columnName + SIZE_BYTES_SUFFIX;
    }

    /** Returns the flat key that marks a column's {@code min} statistic unservable. */
    public static String columnMinUnservableKey(String columnName) {
        return STATS_COL_PREFIX + columnName + MIN_UNSERVABLE_SUFFIX;
    }

    /** Returns the flat key that marks a column's {@code max} statistic unservable. */
    public static String columnMaxUnservableKey(String columnName) {
        return STATS_COL_PREFIX + columnName + MAX_UNSERVABLE_SUFFIX;
    }

    /**
     * Poisons a column's {@code min}/{@code max} in-place: drops the extremum values and writes the unservable
     * markers so MIN/MAX safe-miss to a scan. Count stats (row/null/value counts) are left intact. Used when
     * the extremum cannot be trusted: a declared retype, a text pin, or an {@code UNSIGNED_LONG} planner
     * type folding a signed integer harvest. Callers that also cannot trust counts (text FIRST_FILE_WINS
     * unrepresentable, a failed unsigned encode, a declared narrowing the scan would still coerce) drop
     * the count keys after this method.
     */
    public static void poisonColumnExtrema(Map<String, Object> statsMap, String columnName) {
        statsMap.remove(columnMinKey(columnName));
        statsMap.remove(columnMaxKey(columnName));
        statsMap.put(columnMinUnservableKey(columnName), Boolean.TRUE);
        statsMap.put(columnMaxUnservableKey(columnName), Boolean.TRUE);
    }

    /**
     * Copies fold-level unservability onto a per-file or per-range harvest so split merge cannot
     * serve a column the coordinator fold already dropped or poisoned. Only columns the fold
     * mentions are touched. When {@code folded} marks the minimum or the maximum unservable, the harvest's
     * same extremum is poisoned and the other one is kept. When {@code folded} has neither a value count nor a null count for that column,
     * harvest counts are dropped. Returns {@code harvest} when nothing changes. {@code harvest}
     * is not mutated.
     */
    @Nullable
    public static Map<String, Object> alignHarvestWithFold(@Nullable Map<String, Object> harvest, @Nullable Map<String, Object> folded) {
        if (harvest == null || harvest.isEmpty() || folded == null || folded.isEmpty()) {
            return harvest;
        }
        Map<String, Object> out = null;
        for (String column : columnNamesIn(harvest)) {
            boolean foldMinPoisoned = Boolean.TRUE.equals(folded.get(columnMinUnservableKey(column)));
            boolean foldMaxPoisoned = Boolean.TRUE.equals(folded.get(columnMaxUnservableKey(column)));
            boolean foldPoisoned = foldMinPoisoned || foldMaxPoisoned;
            boolean foldHasCounts = folded.containsKey(columnValueCountKey(column)) || folded.containsKey(columnNullCountKey(column));
            boolean foldHasExtrema = folded.containsKey(columnMinKey(column)) || folded.containsKey(columnMaxKey(column)) || foldPoisoned;
            if (foldHasCounts == false && foldHasExtrema == false) {
                continue;
            }
            boolean foldDroppedCounts = foldHasCounts == false
                && (harvest.containsKey(columnValueCountKey(column)) || harvest.containsKey(columnNullCountKey(column)));
            if (foldPoisoned == false && foldDroppedCounts == false) {
                continue;
            }
            if (out == null) {
                out = new HashMap<>(harvest);
            }
            if (foldMinPoisoned) {
                out.remove(columnMinKey(column));
                out.put(columnMinUnservableKey(column), Boolean.TRUE);
            }
            if (foldMaxPoisoned) {
                out.remove(columnMaxKey(column));
                out.put(columnMaxUnservableKey(column), Boolean.TRUE);
            }
            if (foldDroppedCounts) {
                out.remove(columnValueCountKey(column));
                out.remove(columnNullCountKey(column));
            }
        }
        return out != null ? out : harvest;
    }

    /**
     * Puts a column's independently verified statistics back after {@link #alignHarvestWithFold}. Dataset-level
     * poison must not discard per-split bounds used for prune, nor the counts that let a covering filter MATCH.
     * {@code columns} are the ones this file rescaled exactly ({@link #rescaleDeclaredEpochColumns}: every value
     * in range, so no cell fails coercion), which makes both its extrema and its {@code value_count} /
     * {@code null_count} the scan's. Whether a whole row survives (another column failing under {@code skip_row})
     * is outside this column: the split's {@code row_count} carries that same assumption, and these counts never
     * exceed it. Other columns stay as the fold left them.
     */
    @Nullable
    public static Map<String, Object> restoreVerifiedColumnStats(
        @Nullable Map<String, Object> afterFold,
        @Nullable Map<String, Object> beforeFold,
        Set<String> columns
    ) {
        if (afterFold == null || beforeFold == null || columns == null || columns.isEmpty()) {
            return afterFold;
        }
        Map<String, Object> out = null;
        for (String column : columns) {
            Object min = beforeFold.get(columnMinKey(column));
            Object max = beforeFold.get(columnMaxKey(column));
            if (min == null && max == null) {
                continue;
            }
            Object valueCount = beforeFold.get(columnValueCountKey(column));
            Object nullCount = beforeFold.get(columnNullCountKey(column));
            boolean foldPoisoned = Boolean.TRUE.equals(afterFold.get(columnMinUnservableKey(column)))
                || Boolean.TRUE.equals(afterFold.get(columnMaxUnservableKey(column)));
            if (foldPoisoned == false
                && Objects.equals(afterFold.get(columnMinKey(column)), min)
                && Objects.equals(afterFold.get(columnMaxKey(column)), max)
                && Objects.equals(afterFold.get(columnValueCountKey(column)), valueCount)
                && Objects.equals(afterFold.get(columnNullCountKey(column)), nullCount)) {
                continue;
            }
            if (out == null) {
                out = new HashMap<>(afterFold);
            }
            if (min != null) {
                out.put(columnMinKey(column), min);
                out.remove(columnMinUnservableKey(column));
            }
            if (max != null) {
                out.put(columnMaxKey(column), max);
                out.remove(columnMaxUnservableKey(column));
            }
            if (valueCount != null) {
                out.put(columnValueCountKey(column), valueCount);
            }
            if (nullCount != null) {
                out.put(columnNullCountKey(column), nullCount);
            }
        }
        return out == null ? afterFold : out;
    }

    /**
     * The column name a flat {@code _stats.columns.<name>.<suffix>} key belongs to, or {@code null}
     * when {@code key} is not a per-column stat key. Splits on the last dot so a dotted column name
     * ({@code _stats.columns.a.b.min} -> {@code a.b}) survives.
     */
    @Nullable
    private static String columnNameOfStatKey(String key) {
        if (key.startsWith(STATS_COL_PREFIX) == false) {
            return null;
        }
        String rest = key.substring(STATS_COL_PREFIX.length());
        int dotIdx = rest.lastIndexOf('.');
        return dotIdx <= 0 ? null : rest.substring(0, dotIdx);
    }

    /** Every column name mentioned by a per-column stat key in {@code statsMap}. */
    private static Set<String> columnNamesIn(Map<String, Object> statsMap) {
        Set<String> names = new HashSet<>();
        for (String key : statsMap.keySet()) {
            String name = columnNameOfStatKey(key);
            if (name != null) {
                names.add(name);
            }
        }
        return names;
    }

    /**
     * Rewrites each named column to the all-null contract {@link SplitStats} already skips without
     * poisoning siblings: {@code value_count = 0}, {@code null_count = row_count}, no min/max, no
     * unservable markers. Used when a footer read discards the column (the planner type cannot
     * represent the file type). Returns a new map; {@code statsMap} is not mutated. {@code row_count}
     * is unchanged.
     */
    public static Map<String, Object> rewriteColumnsAsAllNull(Map<String, Object> statsMap, Collection<String> columnNames) {
        if (statsMap == null || statsMap.isEmpty() || columnNames == null || columnNames.isEmpty()) {
            return statsMap;
        }
        Map<String, Object> out = new HashMap<>(statsMap);
        Object rowCount = out.get(STATS_ROW_COUNT);
        long nulls = rowCount instanceof Number n ? n.longValue() : 0L;
        for (String columnName : columnNames) {
            out.put(columnValueCountKey(columnName), 0L);
            out.put(columnNullCountKey(columnName), nulls);
            out.remove(columnMinKey(columnName));
            out.remove(columnMaxKey(columnName));
            out.remove(columnMinUnservableKey(columnName));
            out.remove(columnMaxUnservableKey(columnName));
        }
        return out;
    }

    /**
     * Drops each named column's count family ({@code value_count} / {@code null_count}), leaving extrema,
     * the unservable markers and {@code row_count} untouched. Used when a harvest counted cells the scan
     * will not produce, so the counts describe a read that never happens: summing them would under- or
     * over-count. The column family itself survives via whatever extrema keys remain, which is what keeps
     * {@code SplitStats} reporting {@code -1} (unknown, safe-miss) rather than treating the column as absent
     * and serving {@code rowCount - rowCount = 0}. Returns a new map; {@code statsMap} is not mutated.
     */
    public static Map<String, Object> removeColumnCounts(Map<String, Object> statsMap, Collection<String> columnNames) {
        if (statsMap == null || statsMap.isEmpty() || columnNames == null || columnNames.isEmpty()) {
            return statsMap;
        }
        Map<String, Object> out = new HashMap<>(statsMap);
        for (String columnName : columnNames) {
            out.remove(columnValueCountKey(columnName));
            out.remove(columnNullCountKey(columnName));
        }
        return out;
    }

    /**
     * Rewrites each named column's min/max from a raw signed harvest into the {@code UNSIGNED_LONG}
     * in-memory domain ({@link DeclaredTypeCoercions#coerceToUnsignedLong}). A value that cannot be
     * coerced poisons that column's extrema so MIN/MAX scan and is added to {@code failedColumns}.
     * One map copy. {@code statsMap} is not mutated. Counts stay on the per-file map so a footer
     * merge does not treat the file as all-null; the caller drops merged counts for any column
     * named in {@code failedColumns}.
     */
    static Map<String, Object> encodeColumnExtremaAsUnsignedLong(
        Map<String, Object> statsMap,
        Collection<String> columnNames,
        Set<String> failedColumns
    ) {
        if (statsMap == null || statsMap.isEmpty() || columnNames == null || columnNames.isEmpty()) {
            return statsMap;
        }
        Map<String, Object> out = new HashMap<>(statsMap);
        for (String columnName : columnNames) {
            try {
                Object min = out.get(columnMinKey(columnName));
                if (min instanceof Number n) {
                    out.put(columnMinKey(columnName), DeclaredTypeCoercions.coerceToUnsignedLong(n));
                }
                Object max = out.get(columnMaxKey(columnName));
                if (max instanceof Number n) {
                    out.put(columnMaxKey(columnName), DeclaredTypeCoercions.coerceToUnsignedLong(n));
                }
            } catch (IllegalArgumentException e) {
                poisonColumnExtrema(out, columnName);
                failedColumns.add(columnName);
            }
        }
        return out;
    }

    // All seven per-column stat suffixes, for the declared-overlay rekey: a column's whole stat family moves together,
    // including the unservable markers (an upstream extrema poison must survive a path rename).
    private static final String[] COLUMN_STAT_SUFFIXES = {
        NULL_COUNT_SUFFIX,
        VALUE_COUNT_SUFFIX,
        MIN_SUFFIX,
        MAX_SUFFIX,
        SIZE_BYTES_SUFFIX,
        MIN_UNSERVABLE_SUFFIX,
        MAX_UNSERVABLE_SUFFIX };

    /**
     * The declared-schema overlay's stats boundary, after reconciliation-normalize and commit-time coercion.
     * Stats are produced keyed by <b>physical</b> (file) column names holding <b>inferred</b>-type
     * values; the declared overlay renames/retypes the plan afterwards, so without this the warm path serves physical-keyed
     * stats under logical names (a renamed {@code COUNT(col)} serves 0) and inferred-type extrema/counts a coerced scan
     * never produces. This (1) REKEYS every per-column stat family physical&rarr;logical for each {@code path} rename — a
     * pure move changes no value, so the rekeyed stats stay exactly correct and warm serving survives the rename; (2)
     * POISONS the extrema and DROPS {@code value_count}/{@code null_count} for {@code poisonColumns} (declared retype or
     * declared date format — read-time coercion can null cells and re-represent values, so no pre-coercion stat is
     * trustworthy); (3) DROPS every per-column stat of a file column that carries a renamed column's logical name but is
     * not that rename's source ({@link #shadowedByRename}): the scan reads the source under that name, never this
     * column. {@code row_count}/{@code file_count}/{@code size_bytes} and non-column keys are untouched, so
     * {@code COUNT(*)} stays warm and the cost estimator keeps its byte signal. Returns the input instance unchanged when
     * there is nothing to do; otherwise a new map (inputs are routinely {@code Map.copyOf}-immutable).
     *
     * @param physicalToLogical physical&rarr;logical name moves (the inverse of {@code DeclaredReadSpec#renames}; 1:1 by
     *                          validation, so the inverse is well-defined)
     * @param poisonColumns     LOGICAL names whose extrema + counts must safe-miss
     */
    public static Map<String, Object> overlayDeclaredSchemaOnStats(
        Map<String, Object> statsMap,
        Map<String, String> physicalToLogical,
        Set<String> poisonColumns
    ) {
        if (statsMap == null || statsMap.isEmpty() || (physicalToLogical.isEmpty() && poisonColumns.isEmpty())) {
            return statsMap;
        }
        Map<String, Object> out = new HashMap<>(statsMap);
        // Two-phase move: renames may swap/chain (logical `a`->physical `b` while `b`->`a` — the overlap
        // PhysicalNames.noLogicalNamesRemain documents), so remove ALL source families first, then write.
        Map<String, Object> staged = new HashMap<>();
        for (Map.Entry<String, String> move : physicalToLogical.entrySet()) {
            String physicalPrefix = STATS_COL_PREFIX + move.getKey();
            String logicalPrefix = STATS_COL_PREFIX + move.getValue();
            for (String suffix : COLUMN_STAT_SUFFIXES) {
                Object value = out.remove(physicalPrefix + suffix);
                if (value != null) {
                    staged.put(logicalPrefix + suffix, value);
                }
            }
        }
        // A file column named like a renamed column's logical name, but not the column that logical name is read from,
        // is not what the query reads under that name: the scan reads the rename's source. Its statistics are dropped
        // rather than served under the logical name, whether or not the source is present in this file.
        // Every name here is a rename's logical name, so it is shadowed exactly when it is no rename's source.
        for (String logical : physicalToLogical.values()) {
            if (physicalToLogical.containsKey(logical) == false) {
                for (String suffix : COLUMN_STAT_SUFFIXES) {
                    out.remove(STATS_COL_PREFIX + logical + suffix);
                }
            }
        }
        out.putAll(staged);
        if (physicalToLogical.isEmpty() == false && out.containsKey(MULTIVALUED_COLUMNS_KEY)) {
            Set<String> rekeyed = rekeyMultivaluedColumns(multivaluedColumnNames(out), physicalToLogical);
            out.put(MULTIVALUED_COLUMNS_KEY, List.copyOf(rekeyed));
        }
        for (String column : poisonColumns) {
            poisonColumnExtrema(out, column);        // drops .min/.max, writes both unservable markers
            out.remove(columnValueCountKey(column)); // count-family unknown, not zero: SplitStats.of defaults both
            out.remove(columnNullCountKey(column));  // to -1 -> COUNT(col) safe-misses; COUNT(*) is unaffected
        }
        return out;
    }

    /**
     * Whether the file column {@code physical} carries the logical name of a column a {@code path} rename reads from
     * another file column, so that no logical column is read from it under its own name.
     *
     * @param physicalToLogical physical&rarr;logical name moves (the inverse of {@code DeclaredReadSpec#renames})
     */
    static boolean shadowedByRename(String physical, Map<String, String> physicalToLogical) {
        return physicalToLogical.containsKey(physical) == false && physicalToLogical.containsValue(physical);
    }

    /**
     * Exact linear scale of a declared epoch-format column: the declared type plus the units-per-tick from
     * {@link DeclaredTypeCoercions#declaredEpochFormatScale}. Keyed by <b>logical</b> name, matching
     * {@code DeclaredReadSpec#dateFormats}.
     */
    public record EpochScale(DataType declaredType, long scale) {}

    /**
     * Result of {@link #rescaleDeclaredEpochColumns}: a possibly-copied stats map with <b>physical</b> extrema
     * rewritten in the declared unit, and the <b>logical</b> names whose extrema are now trustworthy (callers
     * {@code poison.removeAll(unpoisoned)} before {@link #overlayDeclaredSchemaOnStats}, which is the only rekey).
     */
    public record EpochRescale(Map<String, Object> stats, Set<String> unpoisoned) {
        public static EpochRescale none(Map<String, Object> stats) {
            return new EpochRescale(stats, Set.of());
        }
    }

    /**
     * Exact-epoch declared columns whose footer extrema can be rescaled instead of poisoned. Calendar and
     * compound formats ({@code yyyyMMdd}, {@code a||b}) admit no scale and are omitted — they stay poisoned.
     *
     * @param dateFormats   logical name &rarr; declared pattern ({@code DeclaredReadSpec#dateFormats})
     * @param declaredTypes logical name &rarr; declared type (the overlaid schema)
     */
    public static Map<String, EpochScale> epochScales(Map<String, String> dateFormats, Map<String, DataType> declaredTypes) {
        if (dateFormats == null || dateFormats.isEmpty() || declaredTypes == null || declaredTypes.isEmpty()) {
            return Map.of();
        }
        Map<String, EpochScale> out = new HashMap<>();
        for (Map.Entry<String, String> entry : dateFormats.entrySet()) {
            DataType declaredType = declaredTypes.get(entry.getKey());
            if (declaredType == null) {
                continue;
            }
            Long scale = DeclaredTypeCoercions.declaredEpochFormatScale(entry.getValue(), declaredType);
            if (scale != null) {
                out.put(entry.getKey(), new EpochScale(declaredType, scale));
            }
        }
        return out.isEmpty() ? Map.of() : Map.copyOf(out);
    }

    /**
     * Rescales footer min/max of declared {@code epoch_second}/{@code epoch_millis} columns from the file's
     * physical INTEGER/LONG ticks into the declared type's storage unit, in place on <b>physical</b> keys.
     * Overlay is the only rekey: writing logical {@code @timestamp} here would be overwritten when overlay
     * moves {@code start}'s still-raw family onto that name.
     * <p>
     * A column is unpoisoned only when every predicate holds: the declared format has an exact scale, the
     * inferred physical type is LONG or INTEGER (UNSIGNED_LONG and DOUBLE stay poisoned), both extrema are
     * present as {@link Number} (INTEGER harvests arrive as {@link Integer}), both sit in
     * {@code [epochMinRaw, epochMaxRaw]}, neither already carries an unservable marker, and the column is not shadowed
     * by a rename ({@link #shadowedByRename}: the logical name is read from another file column). Out-of-range
     * extrema stay poisoned — a valid superset of the scan, but one rule is cheaper than two. Counts are
     * kept (in-range &rarr; no cell fails). Copy-on-write: inputs are routinely {@code Map.copyOf}.
     *
     * @param physicalToLogical      physical &rarr; logical (the inverse of {@code DeclaredReadSpec#renames})
     * @param epochScales            logical &rarr; scale, from {@link #epochScales}
     * @param inferredPhysicalTypes  physical &rarr; inferred type
     */
    public static EpochRescale rescaleDeclaredEpochColumns(
        Map<String, Object> statsMap,
        Map<String, String> physicalToLogical,
        Map<String, EpochScale> epochScales,
        Map<String, DataType> inferredPhysicalTypes
    ) {
        if (statsMap == null
            || statsMap.isEmpty()
            || epochScales == null
            || epochScales.isEmpty()
            || inferredPhysicalTypes == null
            || inferredPhysicalTypes.isEmpty()) {
            return EpochRescale.none(statsMap);
        }
        Map<String, String> moves = physicalToLogical == null ? Map.of() : physicalToLogical;
        Map<String, Object> out = null;
        Set<String> unpoisoned = null;
        for (Map.Entry<String, DataType> inferred : inferredPhysicalTypes.entrySet()) {
            DataType physicalType = inferred.getValue();
            if (physicalType != DataType.LONG && physicalType != DataType.INTEGER) {
                continue;
            }
            String physical = inferred.getKey();
            String logical = moves.getOrDefault(physical, physical);
            EpochScale epochScale = epochScales.get(logical);
            if (epochScale == null) {
                continue;
            }
            if (shadowedByRename(physical, moves)) {
                continue;
            }
            if (Boolean.TRUE.equals(statsMap.get(columnMinUnservableKey(physical)))
                || Boolean.TRUE.equals(statsMap.get(columnMaxUnservableKey(physical)))) {
                continue;
            }
            Object min = statsMap.get(columnMinKey(physical));
            Object max = statsMap.get(columnMaxKey(physical));
            if (min instanceof Number == false || max instanceof Number == false) {
                continue;
            }
            Long scaledMin = DeclaredTypeCoercions.scaleEpochExtremum(
                ((Number) min).longValue(),
                epochScale.declaredType(),
                epochScale.scale()
            );
            Long scaledMax = DeclaredTypeCoercions.scaleEpochExtremum(
                ((Number) max).longValue(),
                epochScale.declaredType(),
                epochScale.scale()
            );
            if (scaledMin == null || scaledMax == null) {
                continue;
            }
            if (out == null) {
                out = new HashMap<>(statsMap);
            }
            out.put(columnMinKey(physical), scaledMin);
            out.put(columnMaxKey(physical), scaledMax);
            if (unpoisoned == null) {
                unpoisoned = new HashSet<>();
            }
            unpoisoned.add(logical);
        }
        if (unpoisoned == null) {
            return EpochRescale.none(statsMap);
        }
        return new EpochRescale(out, Set.copyOf(unpoisoned));
    }

    /**
     * Restricts cached statistics to what a read of shape {@code expectedReadConfig} may legitimately be served — the
     * serve-side dual of the publish gate.
     * <p>
     * An entry's statistics measure the rows the read that produced them produced, so a read of a different shape
     * must not be handed them. The physical record count is the exception, and only where the producer licensed it
     * ({@link ExternalStats#ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY}): under {@code FAIL_FAST} that count is the same number
     * for every declaration.
     * <p>
     * The gate bites only when the entry carries a read configuration at all. An entry stamped by a rail that computes none is
     * left exactly as it was before read configurations existed, so the columnar readers — which harvest without stamping — keep
     * their current warmth instead of silently going cold.
     */
    public static Map<String, Object> restrictToReadConfig(Map<String, Object> stats, String expectedReadConfig) {
        if (stats == null || stats.isEmpty()) {
            return stats;
        }
        Object entryReadConfig = stats.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY);
        if (entryReadConfig == null || Objects.equals(entryReadConfig, expectedReadConfig)) {
            return stats;
        }
        boolean countSurvives = ExternalStats.rowCountCrossesReadConfigs(stats);
        Map<String, Object> restricted = new HashMap<>(stats.size());
        for (Map.Entry<String, Object> entry : stats.entrySet()) {
            String key = entry.getKey();
            boolean drop = key.startsWith(STATS_COL_PREFIX) || (countSurvives == false && key.equals(STATS_ROW_COUNT));
            if (drop == false) {
                restricted.put(key, entry.getValue());
            }
        }
        return restricted;
    }

    /**
     * The widened-column pin's stats boundary — the sibling of {@link #overlayDeclaredSchemaOnStats} for the
     * {@code union_by_name} reconciliation path. When a text file's shared column is inferred from a narrow sampled
     * prefix and then read at the wider reconciled type (the pin), an out-of-sample value that does not fit the narrow
     * type is null-filled (or its whole row dropped under {@code skip_row}) when that same file is read solo at the
     * narrow type. The per-file stats cache identity is read-schema-blind ({@code (path, mtime, config)}), so a solo
     * narrow read and the pinned wider read share one entry: the harvested {@code value_count}/{@code null_count} are
     * short by the null-filled cells and the extremum is the narrow-read value, none of which a wider read would
     * produce. These are wrong VALUES, not merely a wrong unit, so {@link #normalizeStatsToReconciled} and the
     * cache-path coercion cannot rescue them. For each {@code pinnedColumns} entry this POISONS the extrema and DROPS
     * {@code value_count}/{@code null_count} so the column safe-misses to a scan; {@code dropRowCount} additionally
     * drops {@code row_count} for the {@code skip_row} case, where the narrow read dropped whole rows and even
     * {@code COUNT(*)} would be short. {@code size_bytes} and non-column keys are untouched. Returns the input instance
     * unchanged when there is nothing to do; otherwise a new map (inputs are routinely {@code Map.copyOf}-immutable).
     *
     * @param pinnedColumns columns whose read type was pinned above their inferred type
     * @param dropRowCount  whether the error policy drops whole rows ({@code skip_row}), making {@code row_count} stale too
     */
    public static Map<String, Object> overlayPinnedColumnsOnStats(
        Map<String, Object> statsMap,
        Set<String> pinnedColumns,
        boolean dropRowCount
    ) {
        if (statsMap == null || statsMap.isEmpty() || pinnedColumns.isEmpty()) {
            return statsMap;
        }
        Map<String, Object> out = new HashMap<>(statsMap);
        // A dropped row is not column-scoped damage. Every column's counts and extrema are computed over the rows
        // that SURVIVED, so when the narrow read dropped whole rows, no column's statistics describe the row set
        // this read would produce — not just the pinned ones. Poison the file's whole column vocabulary in that
        // case; poisoning only `pinnedColumns` would leave an untouched column serving a value harvested over a
        // smaller row set (a wrong MIN/COUNT, not a stale one).
        for (String column : dropRowCount ? columnsPresentIn(out) : pinnedColumns) {
            poisonColumnExtrema(out, column);
            out.remove(columnValueCountKey(column));
            out.remove(columnNullCountKey(column));
            if (dropRowCount) {
                // Bytes of the SURVIVING values, so a row drop moves it exactly like the counts do. Dropped rather
                // than poisoned because its only consumer is a filter-ordering cost estimate, which degrades to
                // "unknown" gracefully; the commit-side sibling already removes it, so this keeps the two symmetric.
                out.remove(STATS_COL_PREFIX + column + SIZE_BYTES_SUFFIX);
            }
        }
        if (dropRowCount) {
            out.remove(STATS_ROW_COUNT);
        }
        return out;
    }

    /**
     * The column names a flat stats map carries, recovered by matching the statistic SUFFIX rather than splitting on
     * the first dot: a column name can itself contain dots (an {@code id.path} rename reaches arbitrary physical
     * names), so a name-first split would truncate them.
     */
    private static Set<String> columnsPresentIn(Map<String, Object> statsMap) {
        Set<String> columns = new HashSet<>();
        for (String key : statsMap.keySet()) {
            if (key.startsWith(STATS_COL_PREFIX) == false) {
                continue;
            }
            for (String suffix : COLUMN_STAT_SUFFIXES) {
                if (key.endsWith(suffix)) {
                    columns.add(key.substring(STATS_COL_PREFIX.length(), key.length() - suffix.length()));
                    break;
                }
            }
        }
        return columns;
    }

    /**
     * The widened-column pin's stats boundary on the COMMIT path: the sibling of {@link #overlayPinnedColumnsOnStats},
     * which is the serve-side boundary. The two guard opposite directions of the same read-schema-blind cache identity
     * ({@code (path, mtime, config)}, no read-type component; see
     * {@link org.elasticsearch.xpack.esql.datasources.cache.SchemaCacheKey}): a solo narrow read and a widening glob's
     * pinned wider read of the same file share one cache entry. The serve-side overlay stops a widening query from SERVING
     * the narrow read's stale stats; this stops a widening read's harvest from COMMITTING (and so polluting) the entry a
     * solo narrow read serves. A pinned wider read parses an out-of-sample value the narrow read null-filled (or
     * row-dropped under {@code skip_row}), so its harvested {@code value_count} / {@code null_count} / extrema for a pinned
     * column are values the narrow read never produces.
     * <p>
     * Unlike the serve-side overlay this STRIPS each pinned column's whole stat family rather than poisoning it: the commit
     * is a last-writer-wins {@code putAll} into the shared entry, so removing the pinned column's keys leaves the solo
     * narrow read's own correct stats intact and warm. A poison marker would instead persist into the shared entry and make
     * the narrow read safe-miss too. Under {@code dropRowCount} ({@code skip_row}, where a narrow-read parse failure drops
     * the whole row) {@code row_count} is stripped as well. {@code size_bytes} and non-column keys are untouched. Returns
     * the input instance unchanged when there is nothing to do; otherwise a new map (inputs are routinely
     * {@code Map.copyOf}-immutable).
     *
     * @param pinnedColumns columns whose read type was pinned above their inferred type for the harvested read
     * @param dropRowCount  whether the error policy drops whole rows ({@code skip_row}), making {@code row_count} stale too
     */
    public static Map<String, Object> removeColumnStatFamilies(
        Map<String, Object> statsMap,
        Set<String> pinnedColumns,
        boolean dropRowCount
    ) {
        if (statsMap == null || statsMap.isEmpty() || pinnedColumns.isEmpty()) {
            return statsMap;
        }
        Map<String, Object> out = new HashMap<>(statsMap);
        // Row-scope, as on the serve side: when this read dropped whole rows, every column's harvested counts and
        // extrema describe a row set the sharing reads never saw, so none of them may commit — not only the pinned
        // columns'.
        for (String column : dropRowCount ? columnsPresentIn(out) : pinnedColumns) {
            String prefix = STATS_COL_PREFIX + column;
            for (String suffix : COLUMN_STAT_SUFFIXES) {
                out.remove(prefix + suffix);
            }
        }
        if (dropRowCount) {
            out.remove(STATS_ROW_COUNT);
        }
        return out;
    }

    /**
     * Compares two keyword/text stat extrema in UTF-8 byte order — the SAME order the runtime keyword MIN/MAX
     * aggregators and comparisons use ({@link BytesRef} unsigned-byte order) — NOT {@link String#compareTo}'s
     * UTF-16 code-unit order, which disagrees for supplementary (astral) chars vs BMP chars in
     * {@code [U+E000..U+FFFF]}. Accepts either representation a stat value takes: {@code String} (parquet footer)
     * or {@link BytesRef} (text harvest). Single owner of keyword-stat ordering: the cross-file fold
     * ({@code SplitStats.mergedMin}/{@code mergedMax}), the split-filter classifier ({@code StatValueComparator}),
     * and the parquet cross-row-group fold ({@code ParquetFormatReader}) all delegate here.
     */
    public static int compareKeywordUtf8(Object a, Object b) {
        BytesRef ba = a instanceof BytesRef br ? br : new BytesRef((String) a);
        BytesRef bb = b instanceof BytesRef br ? br : new BytesRef((String) b);
        return ba.compareTo(bb);
    }

    /**
     * Normalizes a per-file stat map's {@code min}/{@code max} to the RECONCILED column type, at the boundary
     * where BOTH the file's own type and the multi-file reconciled type are known (multi-file discovery /
     * split construction). Per-file stats are stored in the file's LOCAL unit/representation, but every warm
     * consumer — the split-filter classifier, the filtered/whole-file merge, the source-level fold, and the
     * MIN/MAX serve — reads the value AS the reconciled type ({@code af.dataType()}) with no further rescale.
     * Normalizing here, once, is what makes those consumers correct instead of comparing file-local units
     * unit-blind. {@code fileTypes} are the file's footer or inferred types, not a pinned or unified type.
     * Three cases need it:
     * <ul>
     *   <li><b>Temporal widening</b>: a {@code DATETIME} (epoch-millis) file column reconciled to
     *   {@code DATE_NANOS} (epoch-nanos) has its min/max rescaled ×1e6 ({@link Math#multiplyExact}); on
     *   overflow the value is dropped and the unservable marker written (safe-miss), never a wrong nanos value.</li>
     *   <li><b>Representation change</b>: a numeric/temporal file column reconciled to {@code KEYWORD}/{@code TEXT}
     *   ({@link org.elasticsearch.xpack.esql.datasources.SchemaReconciliation}'s non-widenable fallback) would be
     *   served under lexicographic/stringified order, not numeric, so its numeric min/max is dropped and the
     *   marker written (safe-miss).</li>
     *   <li><b>Numeric widen to {@code DOUBLE}</b>: a file column that {@link TypeWidening#join}s to
     *   {@code DOUBLE} ({@code INTEGER} or {@code LONG}) has its extrema widened with
     *   {@link Number#doubleValue()}, matching {@link ColumnStatTypeSupport.StatCoercion#WIDEN_DOUBLE}.
     *   A raw {@code Long} plus {@code Double} fold still poisons; this convert happens first so the
     *   fold sees two doubles.</li>
     * </ul>
     * Count stats (value_count/null_count/row_count) are unit- and representation-independent and pass through.
     * The unservable marker (not a bare removal) is written so marker-wins normalization in {@code SplitStats.of}
     * forces a safe-miss even if a later overlay would otherwise resurrect a stale value. Returns the input
     * unchanged when no column needed normalization.
     */
    public static Map<String, Object> normalizeStatsToReconciled(
        Map<String, Object> statsMap,
        Map<String, DataType> fileTypes,
        Map<String, DataType> reconciledTypes
    ) {
        if (statsMap == null || statsMap.isEmpty() || fileTypes == null || reconciledTypes == null) {
            return statsMap;
        }
        Map<String, Object> out = null; // copied lazily, only if a column actually needs a change
        for (Map.Entry<String, DataType> entry : reconciledTypes.entrySet()) {
            String col = entry.getKey();
            DataType reconciled = entry.getValue();
            DataType file = fileTypes.get(col);
            if (file == null || file == reconciled) {
                continue; // column absent from this file, or already the reconciled type
            }
            for (String[] pair : List.of(
                new String[] { columnMinKey(col), columnMinUnservableKey(col) },
                new String[] { columnMaxKey(col), columnMaxUnservableKey(col) }
            )) {
                Object value = statsMap.get(pair[0]);
                if (value instanceof Number == false) {
                    continue;
                }
                Object normalized = normalizeExtremumToReconciled((Number) value, file, reconciled);
                if (normalized != null) {
                    if (normalized.equals(value)) {
                        continue; // no change
                    }
                    if (out == null) {
                        out = new HashMap<>(statsMap);
                    }
                    out.put(pair[0], normalized);
                } else {
                    if (out == null) {
                        out = new HashMap<>(statsMap);
                    }
                    out.remove(pair[0]);
                    out.put(pair[1], Boolean.TRUE);
                }
            }
        }
        return out != null ? out : statsMap;
    }

    /** Rescales/validates one extremum from its file type to the reconciled type; {@code null} = not servable. */
    private static Object normalizeExtremumToReconciled(Number value, DataType fileType, DataType reconciledType) {
        if (fileType == DataType.DATETIME && reconciledType == DataType.DATE_NANOS) {
            try {
                return Math.multiplyExact(value.longValue(), 1_000_000L); // epoch-millis → epoch-nanos
            } catch (ArithmeticException overflow) {
                return null; // safe-miss
            }
        }
        if (reconciledType == DataType.KEYWORD || reconciledType == DataType.TEXT) {
            return null; // numeric/temporal served under lexicographic KEYWORD order would be wrong → safe-miss
        }
        if (fileType == DataType.DATE_NANOS && reconciledType == DataType.DATETIME) {
            return null; // widening never narrows nanos→millis; if it somehow reaches here, safe-miss
        }
        ColumnStatTypeSupport support = ColumnStatTypeSupport.of(reconciledType);
        if (support != null
            && support.coercion() == ColumnStatTypeSupport.StatCoercion.WIDEN_DOUBLE
            && TypeWidening.join(fileType, reconciledType) == DataType.DOUBLE) {
            return value.doubleValue();
        }
        return value;
    }

    /**
     * Extracts the size in bytes for a specific column directly from the sourceMetadata map.
     * Returns {@code null} if the metadata is null or the size is absent/non-numeric.
     */
    @Nullable
    public static Long extractColumnSizeBytes(Map<String, Object> sourceMetadata, String columnName) {
        return sourceMetadata != null ? asBoxedLong(sourceMetadata.get(columnSizeBytesKey(columnName))) : null;
    }

    /**
     * Merges per-file {@code _stats.*} maps into a single dataset-wide map.
     * <p>
     * Implements the "implicit nulls" contract for UNION_BY_NAME aggregate pushdown: a column
     * absent from a per-file map (no {@code _stats.columns.<col>.*} keys at all) means the
     * column is physically absent from that file, so its entire row count is folded into the
     * merged {@code null_count} accumulator for that column. This makes
     * {@code Count(col) = totalRowCount - mergedNullCount} correct downstream in
     * {@link org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushStatsToExternalSource}.
     * <p>
     * Format-reader ground truth: Parquet always writes {@code size_bytes} for present columns
     * and ORC always writes {@code null_count}, so any column-family key in a per-file map is
     * sufficient to mark the column as physically present in that file. The rare exception is
     * Parquet writing a column with stats disabled — present, with {@code size_bytes}, but no
     * {@code null_count}. We refuse to fabricate a null count in that case: the cross-file fold marks the
     * column's {@code null_count} poisoned and drops the entry, so downstream consumers see "unknown" and fall
     * back rather than under-count.
     * <p>
     * Min/max/size_bytes accumulators are unchanged: they only sum across files where the
     * column is present, which is the correct semantics regardless of implicit nulls.
     */
    public static Map<String, Object> mergeStatistics(List<Map<String, Object>> splitStats) {
        // Footer formats (Parquet/ORC) always write complete per-file column stats, so an absent
        // column folds into implicit nulls. This is the default for callers that only merge such stats.
        return mergeStatistics(splitStats, true);
    }

    /**
     * @param implicitNullsForAbsentColumn when {@code true} (footer formats), a column absent from a
     *        per-file map is treated as physically absent and its rows fold into the merged null_count
     *        (UNION_BY_NAME semantics). When {@code false} (text formats under partial harvest), a
     *        column absent from any file's stats is "not harvested" -- it may be physically present --
     *        so the merged column is dropped entirely, forcing downstream COUNT/MIN/MAX to safe-miss
     *        (re-scan) rather than undercount or serve a subset extremum.
     */
    public static Map<String, Object> mergeStatistics(List<Map<String, Object>> splitStats, boolean implicitNullsForAbsentColumn) {
        if (splitStats == null || splitStats.isEmpty()) {
            return null;
        }
        if (splitStats.size() == 1) {
            Map<String, Object> single = splitStats.get(0);
            return single != null && single.get(STATS_ROW_COUNT) instanceof Number ? single : null;
        }

        // Fold via the compact model: deserialize each input, fold with the one canonical engine, re-serialize.
        // The equivalence to the former in-place flat-map fold was proven by
        // SplitStatsTests#testFoldMatchesMergeStatisticsDifferential against that fold BEFORE this delegation landed
        // (git history); the test now guards the of/fold/toMap round-trip. The per-field law lives once in
        // SplitStats.mergedMin/mergedMax and the fold's SUM/AND -- there is no longer a parallel per-key law table.
        List<SplitStats> splits = new ArrayList<>(splitStats.size());
        for (Map<String, Object> stats : splitStats) {
            if (stats == null || stats.get(STATS_ROW_COUNT) instanceof Number == false) {
                return null;
            }
            SplitStats s = SplitStats.of(stats);
            if (s == null) {
                return null;
            }
            splits.add(s);
        }
        SplitStats folded = SplitStats.fold(splits, implicitNullsForAbsentColumn);
        if (folded == null) {
            return null;
        }
        // Mutable copy: callers (e.g. ExternalSourceCacheService.mergeStripesAndRekey) re-attach the CACHE-identity
        // keys (mtime, config fingerprint), whose correct fold is caller-specific -- stripes share one mtime, files
        // do not. The SERVE-identity keys are folded here, so no caller can silently lose them.
        Map<String, Object> merged = new HashMap<>(folded.toMap());
        attachFoldedReadConfigIdentity(splitStats, merged);
        return merged;
    }

    /**
     * Folds the serve-identity keys the compact model does not carry, so an N&gt;1 merge cannot silently launder a
     * configuration-dependent measurement into a configuration-less map (the N==1 short-circuit above already
     * preserves them by returning the input). Three states for the read configuration: every input measured by the
     * SAME configuration &rarr; the fold was too, re-attach it; NO input carries one (the columnar readers, which
     * harvest without stamping) &rarr; leave absent, preserving {@link #restrictToReadConfig}'s deliberate
     * pass-through; anything else (disagreeing, or mixed stamped/unstamped) &rarr; stamp
     * {@link ReadConfigFingerprint#MIXED}, which no expected configuration ever equals, so the serve gate strips
     * rather than serving a fold no single read produced. The count licence is an AND, matching
     * {@code ExternalSourceCacheService.foldFragments}: a sum of configuration-independent counts is itself
     * configuration-independent, but one unlicensed input makes the sum depend on how that file's rows were read.
     */
    private static void attachFoldedReadConfigIdentity(List<Map<String, Object>> splitStats, Map<String, Object> merged) {
        String agreed = null;
        boolean mixed = false;
        boolean allLicensed = true;
        boolean first = true;
        for (Map<String, Object> stats : splitStats) {
            String fingerprint = readConfigFingerprint(stats);
            if (first) {
                agreed = fingerprint;
                first = false;
            } else if (Objects.equals(agreed, fingerprint) == false) {
                mixed = true;
            }
            allLicensed &= ExternalStats.rowCountCrossesReadConfigs(stats);
        }
        attachFoldedReadConfigIdentity(mixed, agreed, allLicensed, merged);
    }

    /** One file's stamped read configuration, or null when this harvest did not record one. */
    @Nullable
    static String readConfigFingerprint(@Nullable Map<String, Object> stats) {
        if (stats == null) {
            return null;
        }
        return stats.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY) instanceof String s && s.isEmpty() == false ? s : null;
    }

    /**
     * Writes the folded serve-identity onto {@code merged}. {@code mixed} means the inputs did not share one
     * fingerprint; {@code agreed} is that fingerprint when they did (null when none of them stamped one).
     * {@code allLicensed} is the AND of the per-file count licence.
     */
    static void attachFoldedReadConfigIdentity(boolean mixed, @Nullable String agreed, boolean allLicensed, Map<String, Object> merged) {
        if (mixed) {
            merged.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, ReadConfigFingerprint.MIXED);
        } else if (agreed != null) {
            merged.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, agreed);
        }
        if (allLicensed) {
            merged.put(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY, ExternalStats.ROW_COUNT_LICENCE);
        }
    }

    @Nullable
    private static Long asBoxedLong(Object value) {
        return value instanceof Number n ? n.longValue() : null;
    }

    private static OptionalLong toOptionalLong(Long value) {
        return value != null ? OptionalLong.of(value) : OptionalLong.empty();
    }

    private static class DeserializedColumnStatistics implements SourceStatistics.ColumnStatistics {
        private final Map<String, Object> map;
        private final String colName;

        DeserializedColumnStatistics(Map<String, Object> map, String colName) {
            this.map = map;
            this.colName = colName;
        }

        @Override
        public OptionalLong nullCount() {
            return toOptionalLong(extractColumnNullCount(map, colName));
        }

        @Override
        public OptionalLong valueCount() {
            return toOptionalLong(extractColumnValueCount(map, colName));
        }

        @Override
        public OptionalLong distinctCount() {
            return OptionalLong.empty();
        }

        @Override
        public Optional<Object> minValue() {
            return Optional.ofNullable(extractColumnMin(map, colName));
        }

        @Override
        public Optional<Object> maxValue() {
            return Optional.ofNullable(extractColumnMax(map, colName));
        }

        @Override
        public OptionalLong sizeInBytes() {
            return toOptionalLong(extractColumnSizeBytes(map, colName));
        }
    }
}
