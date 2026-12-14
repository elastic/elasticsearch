/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

/**
 * How a plain column that is not in order gets a skip region: whether it may, how much of its values the bounds of a
 * chunk keep, and the rule that decides whether the bounds are worth keeping.
 *
 * <p>The bounds follow this path. They are off in {@link StringColumnOptions#DEFAULT}, and whoever writes the column opts
 * in, because collecting them costs time whether or not they are kept: a column that is rejected still pays for them at
 * flush and at merge, and only a column whose values are clustered in document order gets that time back from queries.
 * A writer that is opted in collects, for every compressed chunk, the smallest and the largest value, cut to
 * {@code boundBytes} beyond what the two share. At the end of the column, {@link SkipEligibility} scores the bounds and
 * keeps them, which writes the region, or rejects them, which writes none and records the rejection, or concludes
 * nothing. A merge takes over a recorded rejection from its inputs and does not collect again, see
 * {@link InheritedRejection}. A reader uses the region of a column for every term, range, prefix and terms query.
 *
 * <p>These settings are write-time choices and are not recorded in the column. The column records only the result, the
 * region or the rejection. A reader takes the length of each bound from the region, so these settings change what a
 * writer does and nothing a reader needs.
 *
 * @param enabled     whether any plain column that is not written as an ordered one records the bounds of the values each
 *                    compressed chunk owns, where those bounds rule chunks out. Without effect for a column that gets the
 *                    separators of an ordered one, and for a column holding a value longer than a compressed chunk
 * @param boundBytes  the bytes of a chunk's smallest and largest value that its bounds keep beyond what the two share.
 *                    More bytes tell chunks apart whose values start alike, and cost heap while the column is written
 *                    and bytes in the region
 * @param eligibility the rule that decides, from the bounds of a column, whether to keep them
 */
public record AdaptivePlainSkip(boolean enabled, int boundBytes, SkipEligibility eligibility) {

    /** The fewest bytes a chunk bound keeps beyond what the smallest and the largest value of its chunk share. */
    public static final int MIN_BOUND_BYTES = 1;

    /** The most bytes a chunk bound keeps beyond what the smallest and the largest value of its chunk share. */
    public static final int MAX_BOUND_BYTES = 256;

    /** The bound length that a writer uses unless it is told otherwise. It is a heuristic and was not tuned. */
    public static final int DEFAULT_BOUND_BYTES = 64;

    /** Records the bounds with {@link #DEFAULT_BOUND_BYTES} and {@link SkipEligibility#DEFAULT}. */
    public static final AdaptivePlainSkip DEFAULT = of(true);

    public AdaptivePlainSkip {
        if (boundBytes < MIN_BOUND_BYTES || boundBytes > MAX_BOUND_BYTES) {
            throw new IllegalArgumentException(
                "boundBytes must be in [" + MIN_BOUND_BYTES + ", " + MAX_BOUND_BYTES + "], got " + boundBytes
            );
        }
        if (eligibility == null) {
            throw new IllegalArgumentException("an eligibility is required; use SkipEligibility.DEFAULT for the measured one");
        }
    }

    /** The default bound length and eligibility rule, with the skip region on or off. */
    public static AdaptivePlainSkip of(boolean enabled) {
        return new AdaptivePlainSkip(enabled, DEFAULT_BOUND_BYTES, SkipEligibility.DEFAULT);
    }

    public AdaptivePlainSkip withEnabled(boolean enabled) {
        return new AdaptivePlainSkip(enabled, boundBytes, eligibility);
    }

    public AdaptivePlainSkip withBoundBytes(int boundBytes) {
        return new AdaptivePlainSkip(enabled, boundBytes, eligibility);
    }

    public AdaptivePlainSkip withEligibility(SkipEligibility eligibility) {
        return new AdaptivePlainSkip(enabled, boundBytes, eligibility);
    }
}
