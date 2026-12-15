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
 * Decides whether a plain column is worth a skip region, from the bounds its chunks would record. It is the one place
 * that holds the rule, so that the writer asks and does not know how the answer is reached.
 *
 * <p>The rule scores the bounds, then compares the score with thresholds. The score is the share of chunks that a value
 * of the column cannot be ruled out of, averaged over sampled values. A lower score means the bounds rule out more
 * chunks, and one minus it is the share a query for a stored value skips. The sampled values come from entries spread
 * over the column, one from each, drawn by {@link ProbeSampler}. Each is compared with at most
 * {@link #MAX_SCORED_ENTRIES} entries, also spread over the column. Up to that many entries every entry is compared, so
 * the entry a probe came from counts. Above it only a spread subset is compared, and that entry counts only if it is in
 * the subset. The same column always gets the same answer.
 *
 * <p>A column with {@code minEntriesToKeep} or more entries is kept or rejected. A column with fewer entries, but at
 * least {@code minEntriesToReject}, is rejected when its score reaches {@code minScoreToReject}. Otherwise nothing is
 * concluded.
 *
 * <p>For example, take 8 chunks and one probe drawn from each. The row "matches" counts the chunks whose bounds contain
 * the probe, the chunk it came from included, as all eight entries are compared. The bounds are shown uncut. When the
 * bounds do not overlap, a probe matches only its own chunk:
 * <pre>
 * chunk    0         1         2         ...  7
 * bounds   100..199  200..299  300..399  ...  800..899
 * probe    150       250       350       ...  850
 * matches  1         1         1         ...  1          score 8 / (8 * 8) = 0.125
 * </pre>
 * When they overlap, a probe matches every chunk:
 * <pre>
 * chunk    0         1         2         ...  7
 * bounds   100..900  110..910  120..920  ...  170..970
 * probe    500       501       502       ...  507
 * matches  8         8         8         ...  8          score 64 / (8 * 8) = 1.0
 * </pre>
 * A lower score means that a stored value lies within fewer chunk ranges, so a query for it can skip more chunks. The
 * score only measures that. The verdict compares it with the thresholds, and with the defaults the first column is
 * kept and the second rejected.
 *
 * @param sampleSize         the most values the score is averaged over. A column with no more entries than this is
 *                           scored by all of them
 * @param minEntriesToKeep   the fewest entries a region is kept for
 * @param maxScoreToKeep     the highest score a region is kept at
 * @param minEntriesToReject the fewest entries a rejection is concluded from
 * @param minScoreToReject   the lowest score that rejects a column of fewer than {@code minEntriesToKeep} entries
 */
public record SkipEligibility(
    int sampleSize,
    int minEntriesToKeep,
    double maxScoreToKeep,
    int minEntriesToReject,
    double minScoreToReject
) {

    /** The fewest sampled values a score can be averaged over. */
    public static final int MIN_SAMPLE_SIZE = 1;

    /** The largest sample size that can be set. Every sampled value is compared with every scored entry. */
    public static final int MAX_SAMPLE_SIZE = 4096;

    /**
     * The most entries a sampled value is compared with, so that the cost of a score does not grow with the column. A
     * score takes at most {@code sampleSize} times this many comparisons, 262,144 at the defaults.
     */
    static final int MAX_SCORED_ENTRIES = 1024;

    /** Successive multiples of it, taken modulo one, spread evenly without repeating. */
    private static final double GOLDEN_RATIO_FRACTION = 0.6180339887498949;

    /**
     * The sample size and thresholds that a writer uses unless it is told otherwise. They are heuristics and were not
     * tuned. A column of 8 or more entries is kept when a stored value rules out at least a quarter of them, which is a
     * score of at most 0.75, and rejected otherwise. A column of 4 to 7 entries gives a coarser score and is rejected
     * only from 0.9. The constructor checks only the limits that any values must meet.
     */
    public static final SkipEligibility DEFAULT = new SkipEligibility(256, 8, 0.75, 4, 0.9);

    enum Verdict {
        /** The region is written. */
        KEEP,
        /** Too little rules chunks out, and the column records it so that a merge need not find out again. */
        REJECT,
        /** No region, and nothing is concluded about a merge that includes the column. */
        UNDECIDED
    }

    public SkipEligibility {
        if (sampleSize < MIN_SAMPLE_SIZE || sampleSize > MAX_SAMPLE_SIZE) {
            throw new IllegalArgumentException(
                "sampleSize must be in [" + MIN_SAMPLE_SIZE + ", " + MAX_SAMPLE_SIZE + "], got " + sampleSize
            );
        }
        if (minEntriesToReject < 1) {
            throw new IllegalArgumentException("minEntriesToReject must be at least 1, got " + minEntriesToReject);
        }
        if (minEntriesToKeep < minEntriesToReject) {
            throw new IllegalArgumentException(
                "minEntriesToKeep [" + minEntriesToKeep + "] must not be below minEntriesToReject [" + minEntriesToReject + "]"
            );
        }
        if ((maxScoreToKeep >= 0 && maxScoreToKeep <= 1) == false) {
            throw new IllegalArgumentException("maxScoreToKeep must be in [0, 1], got " + maxScoreToKeep);
        }
        if ((minScoreToReject >= 0 && minScoreToReject <= 1) == false) {
            throw new IllegalArgumentException("minScoreToReject must be in [0, 1], got " + minScoreToReject);
        }
        if (maxScoreToKeep > minScoreToReject) {
            throw new IllegalArgumentException(
                "maxScoreToKeep [" + maxScoreToKeep + "] must not exceed minScoreToReject [" + minScoreToReject + "]"
            );
        }
    }

    /**
     * Returns the verdict for a column whose chunks gave {@code entries} entries, with bounds {@code lowers} and
     * {@code uppers} and one value drawn from each entry in {@code probes}. A null lower bound marks an entry with no
     * value, and a null probe is not drawn.
     */
    Verdict assess(int entries, byte[][] lowers, byte[][] uppers, byte[][] probes) {
        return decide(entries, score(lowers, uppers, probes, entries));
    }

    /**
     * Returns the verdict for a column of {@code entries} entries with the given score. A column that reaches
     * {@code minEntriesToKeep} entries is either kept or rejected, so that a merge that includes it does not work its
     * bounds out again. A column with fewer entries is rejected only when nearly every entry overlaps.
     */
    Verdict decide(int entries, double score) {
        if (entries >= minEntriesToKeep) {
            return score <= maxScoreToKeep ? Verdict.KEEP : Verdict.REJECT;
        }
        if (entries >= minEntriesToReject && score >= minScoreToReject) {
            return Verdict.REJECT;
        }
        return Verdict.UNDECIDED;
    }

    /**
     * Returns whether a column of {@code numValues} slots, none longer than {@code maxLength} bytes, can reach
     * {@code minEntriesToReject} entries. Below that, {@link #decide} returns {@link Verdict#UNDECIDED} whatever the
     * bounds are, so capturing them is wasted work.
     */
    boolean canAssess(long numValues, int maxLength, ChunkBounds chunks, int valuesPerBlock) {
        return maxEntries(numValues, maxLength, chunks, valuesPerBlock) >= minEntriesToReject;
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
     * The score of the first {@code entries} entries. A null lower bound marks an entry with no value, which contains
     * nothing, and a null upper bound beside a lower one has no end. A null probe is not drawn. A column with no value
     * scores one.
     */
    double score(byte[][] lowers, byte[][] uppers, byte[][] probes, int entries) {
        final int draws = Math.min(entries, sampleSize);
        final int scored = Math.min(entries, MAX_SCORED_ENTRIES);
        long containing = 0;
        long drawn = 0;
        for (int p = 0; p < draws; p++) {
            final byte[] probe = probes[sampled(p, draws, entries, 0.0)];
            if (probe == null) {
                continue;
            }
            drawn++;
            for (int s = 0; s < scored; s++) {
                final int e = sampled(s, scored, entries, 0.5);
                if (lowers[e] != null
                    && Arrays.compareUnsigned(lowers[e], probe) <= 0
                    && (uppers[e] == null || Arrays.compareUnsigned(probe, uppers[e]) <= 0)) {
                    containing++;
                }
            }
        }
        return drawn == 0 ? 1.0 : (double) containing / ((double) drawn * scored);
    }

    /**
     * Returns the {@code sample}-th of {@code samples} entries spread over {@code entries}. The entries are cut into
     * {@code samples} runs of about equal length and one is taken from each, all of them when there are as many samples
     * as entries. The place within a run varies from run to run, so that data that repeats with the length of a run is
     * not always read at the same point of it. {@code shift} gives two samples of the same column different places.
     */
    static int sampled(int sample, int samples, int entries, double shift) {
        final long start = (long) sample * entries / samples;
        final long length = (long) (sample + 1) * entries / samples - start;
        final double place = (sample * GOLDEN_RATIO_FRACTION + shift) % 1.0;
        return (int) (start + (long) (place * length));
    }
}
