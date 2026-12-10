/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.TransportVersion;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Cuts one Parquet row group into several row windows so a query that pruning reduced to a handful of groups
 * still has a split per driver. A window is a partition of the group's rows, carried on the split because a byte
 * range cannot name rows inside a column chunk.
 */
final class ParquetRowWindows {

    static final TransportVersion VERSION = TransportVersion.fromName("esql_parquet_row_window");

    /** Smallest window. A group is cut only when two of these fit. */
    static final int MIN_ROWS = 16_384;

    static final String ROW_START = "_parquet_row_start";
    static final String ROW_END = "_parquet_row_end";
    static final String SLICE_BYTES = "_parquet_slice_bytes";

    private ParquetRowWindows() {}

    /**
     * How many pieces each candidate group receives. {@code deficit} is the number of extra splits wanted.
     * A piece is added to the group whose current pieces are the widest, and never so that a piece would fall
     * below {@link #MIN_ROWS}.
     */
    static int[] pieces(long[] rowCounts, int deficit) {
        int[] pieces = new int[rowCounts.length];
        for (int i = 0; i < pieces.length; i++) {
            pieces[i] = 1;
        }
        for (int left = deficit; left > 0; left--) {
            int best = -1;
            long bestRowsPerPiece = -1;
            int bestPieces = Integer.MAX_VALUE;
            for (int i = 0; i < rowCounts.length; i++) {
                if (rowCounts[i] / (pieces[i] + 1L) < MIN_ROWS) {
                    continue;
                }
                long rowsPerPiece = rowCounts[i] / pieces[i];
                if (rowsPerPiece > bestRowsPerPiece || (rowsPerPiece == bestRowsPerPiece && pieces[i] < bestPieces)) {
                    best = i;
                    bestRowsPerPiece = rowsPerPiece;
                    bestPieces = pieces[i];
                }
            }
            if (best < 0) {
                break;
            }
            pieces[best]++;
        }
        return pieces;
    }

    /**
     * Statistics of one window. The row count and byte sizes are the group's, scaled by the window's share of its
     * rows, so a per-row width computed from them stays the group's width. Min, max, null count and value count are
     * not true of a slice: the extrema are marked unservable and the counts are dropped, so a later fold scans.
     */
    static SplitStats windowStats(SplitStats parent, long groupRows, long windowRows) {
        Map<String, Object> map = new LinkedHashMap<>(parent.toMap());
        map.put(SourceStatisticsSerializer.STATS_ROW_COUNT, windowRows);
        List<String> keys = new ArrayList<>(map.keySet());
        for (String key : keys) {
            if (key.endsWith(SourceStatisticsSerializer.NULL_COUNT_SUFFIX) || key.endsWith(SourceStatisticsSerializer.VALUE_COUNT_SUFFIX)) {
                map.remove(key);
                continue;
            }
            if (key.endsWith(SourceStatisticsSerializer.MIN_UNSERVABLE_SUFFIX)
                || key.endsWith(SourceStatisticsSerializer.MAX_UNSERVABLE_SUFFIX)) {
                continue;
            }
            if (key.endsWith(SourceStatisticsSerializer.SIZE_BYTES_SUFFIX)) {
                scale(map, key, groupRows, windowRows);
                continue;
            }
            if (key.endsWith(SourceStatisticsSerializer.MIN_SUFFIX)) {
                map.remove(key);
                map.put(
                    key.substring(0, key.length() - SourceStatisticsSerializer.MIN_SUFFIX.length())
                        + SourceStatisticsSerializer.MIN_UNSERVABLE_SUFFIX,
                    Boolean.TRUE
                );
            } else if (key.endsWith(SourceStatisticsSerializer.MAX_SUFFIX)) {
                map.remove(key);
                map.put(
                    key.substring(0, key.length() - SourceStatisticsSerializer.MAX_SUFFIX.length())
                        + SourceStatisticsSerializer.MAX_UNSERVABLE_SUFFIX,
                    Boolean.TRUE
                );
            }
        }
        return SplitStats.of(map);
    }

    /**
     * {@code pieceCount} abutting windows of {@code src}. Byte offset and length stay the group's, so range
     * selection still opens that group; the window lives in the config. A harvest split (no range of its own)
     * becomes a range split of the whole file.
     */
    static List<FileSplit> windows(FileSplit src, long groupRows, int pieceCount) {
        if (pieceCount <= 1) {
            return List.of(src);
        }
        long base = groupRows / pieceCount;
        long remainder = groupRows % pieceCount;
        long cursor = 0;
        boolean alreadyRange = "true".equals(String.valueOf(src.config().get(FileSplitProvider.RANGE_SPLIT_KEY)));
        List<FileSplit> out = new ArrayList<>(pieceCount);
        for (int i = 0; i < pieceCount; i++) {
            long len = base + (i < remainder ? 1 : 0);
            long start = cursor;
            cursor += len;
            Map<String, Object> config = new LinkedHashMap<>(src.config());
            config.put(ROW_START, Long.toString(start));
            config.put(ROW_END, Long.toString(cursor));
            long sliceBytes = groupRows <= 0 ? 1L : Math.max(1L, (long) ((double) src.length() * len / (double) groupRows));
            config.put(SLICE_BYTES, Long.toString(sliceBytes));
            if (alreadyRange == false) {
                config.put(FileSplitProvider.RANGE_SPLIT_KEY, "true");
                config.put(FileSplitProvider.FILE_LENGTH_KEY, Long.toString(src.length()));
            }
            SplitStats stats = src.splitStats() == null ? null : windowStats(src.splitStats(), groupRows, len);
            out.add(
                FileSplit.withSplitStats(
                    src.sourceType(),
                    src.path(),
                    src.offset(),
                    src.length(),
                    src.format(),
                    config,
                    src.partitionValues(),
                    src.columnMapping(),
                    stats,
                    src.readSchema()
                )
            );
        }
        return out;
    }

    private static void scale(Map<String, Object> map, String key, long groupRows, long windowRows) {
        Object value = map.get(key);
        if (value instanceof Number number && groupRows > 0) {
            long raw = number.longValue();
            if (raw <= 0) {
                return;
            }
            long scaled = windowRows == groupRows ? raw : (long) ((double) raw * (double) windowRows / (double) groupRows);
            map.put(key, scaled == 0 ? 1L : scaled);
        }
    }
}
