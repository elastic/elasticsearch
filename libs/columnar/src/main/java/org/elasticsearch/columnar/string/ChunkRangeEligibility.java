/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.elasticsearch.columnar.substrate.ChunkBounds;

import java.util.Arrays;

/**
 * Decides, from the bounds a column's chunks would record, whether a region of {@link ChunkRangeSkip} is worth keeping.
 *
 * <p>The measure is the overlap fraction: the share of entries whose bounds contain a value drawn from the column,
 * averaged over such values. One minus it is the share of chunks a term query for a stored value rules out. The values
 * drawn are the first value of entries taken at a fixed stride, so the same column always gets the same answer.
 */
final class ChunkRangeEligibility {

    enum Verdict {
        /** The region is written. */
        KEEP,
        /** Too little rules chunks out, and the column records it so that a merge need not find out again. */
        REJECT,
        /** No region, and nothing is concluded about a merge that includes the column. */
        UNDECIDED
    }

    /** The fewest entries a region is written for. */
    static final int MIN_ENTRIES_TO_KEEP = 8;

    /** The fewest entries a rejection is concluded from. */
    static final int MIN_ENTRIES_TO_REJECT = 4;

    static final double MAX_OVERLAP_TO_KEEP = 0.75;

    static final double MIN_OVERLAP_TO_REJECT = 0.9;

    private static final int MAX_PROBES = 256;

    private ChunkRangeEligibility() {}

    /**
     * Returns the verdict for a column whose chunks gave {@code entries} entries with the given overlap. A column that
     * reaches {@link #MIN_ENTRIES_TO_KEEP} entries is either kept or rejected, so that a merge that includes it does not
     * work its bounds out again. A column with fewer entries is rejected only when nearly every entry overlaps.
     */
    static Verdict decide(int entries, double overlap) {
        if (entries >= MIN_ENTRIES_TO_KEEP) {
            return overlap <= MAX_OVERLAP_TO_KEEP ? Verdict.KEEP : Verdict.REJECT;
        }
        if (entries >= MIN_ENTRIES_TO_REJECT && overlap >= MIN_OVERLAP_TO_REJECT) {
            return Verdict.REJECT;
        }
        return Verdict.UNDECIDED;
    }

    /**
     * Returns whether a column of {@code numValues} slots, none longer than {@code maxLength} bytes, can reach
     * {@link #MIN_ENTRIES_TO_REJECT} entries. Below that, {@link #decide} returns {@link Verdict#UNDECIDED} whatever the
     * bounds are, so capturing them is wasted work.
     */
    static boolean canReachVerdict(long numValues, int maxLength, ChunkBounds chunks, int valuesPerBlock) {
        return maxEntries(numValues, maxLength, chunks, valuesPerBlock) >= MIN_ENTRIES_TO_REJECT;
    }

    /**
     * Returns a number of entries that a column of {@code numValues} slots, none longer than {@code maxLength} bytes, never
     * exceeds, or {@link Long#MAX_VALUE} where none is known.
     *
     * <p>An entry is the chunk a slot starts in, so each chunk gives at most one. A chunk is closed by bytes, and then
     * holds {@code chunks.targetBytes()} of the at most {@code numValues * maxLength} bytes of the column, or by values,
     * and then holds more than {@code chunks.maxValues() - valuesPerBlock} of its slots, because values are offered a
     * block at a time. One more entry is for the chunk that neither closes: the last one, or the one that slots of no
     * bytes after the last closed chunk name without it ever being written.
     */
    static long maxEntries(long numValues, int maxLength, ChunkBounds chunks, int valuesPerBlock) {
        if (chunks.maxValues() < valuesPerBlock) {
            return Long.MAX_VALUE;
        }
        final long bytes = maxLength > 0 && numValues > Long.MAX_VALUE / maxLength ? Long.MAX_VALUE : numValues * maxLength;
        final long closedByBytes = bytes / chunks.targetBytes();
        final long closedByValues = numValues / (chunks.maxValues() - valuesPerBlock + 1L);
        final long closed = closedByBytes + closedByValues;
        return closed < 0 || closed == Long.MAX_VALUE ? Long.MAX_VALUE : closed + 1;
    }

    /**
     * The overlap fraction of the first {@code entries} entries. A null lower bound marks an entry with no value, which
     * contains nothing, and a null upper bound beside a lower one has no end. A null probe is not drawn. A column with no
     * value overlaps entirely.
     */
    static double overlapFraction(byte[][] lowers, byte[][] uppers, byte[][] probes, int entries) {
        final int stride = Math.max(1, entries / MAX_PROBES);
        long containing = 0;
        long drawn = 0;
        for (int p = 0; p < entries; p += stride) {
            final byte[] probe = probes[p];
            if (probe == null) {
                continue;
            }
            drawn++;
            for (int e = 0; e < entries; e++) {
                if (lowers[e] != null
                    && Arrays.compareUnsigned(lowers[e], probe) <= 0
                    && (uppers[e] == null || Arrays.compareUnsigned(probe, uppers[e]) <= 0)) {
                    containing++;
                }
            }
        }
        return drawn == 0 ? 1.0 : (double) containing / ((double) drawn * entries);
    }
}
