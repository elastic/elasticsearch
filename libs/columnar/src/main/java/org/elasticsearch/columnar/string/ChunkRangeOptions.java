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
 * How a plain column that is not in order gets a skip region: whether it may, and how much of its values the bounds of a
 * chunk keep.
 *
 * <p>The bounds are off in {@link StringColumnOptions#DEFAULT}, and whoever writes the column opts in. The codec does not
 * judge whether they will help: collecting them costs time at flush and at merge, and only a column whose values are
 * clustered in document order gets that time back from queries, so the caller enables them for the columns where that
 * holds. The mapping layer does so for a keyword field without an index that sorts after the primary field of the index
 * sort. A writer that is opted in collects, for every compressed chunk, the smallest and the largest value, cut to
 * {@code boundBytes} beyond what the two share, and writes them as a region. A reader uses the region of a column for
 * range and prefix queries.
 *
 * <p>These settings are write-time choices and are not recorded in the column. A reader takes the length of each bound
 * from the region, so these settings change what a writer does and nothing a reader needs.
 *
 * @param enabled    whether any plain column that is not written as an ordered one records the bounds of the values each
 *                   compressed chunk owns, where those bounds rule chunks out. Without effect for a column that gets the
 *                   separators of an ordered one, and for a column holding a value longer than a compressed chunk
 * @param boundBytes the bytes of a chunk's smallest and largest value that its bounds keep beyond what the two share.
 *                   More bytes tell chunks apart whose values start alike, and cost bytes in the region and in the buffer
 *                   the writer keeps while the column is written
 */
public record ChunkRangeOptions(boolean enabled, int boundBytes) {

    /** The fewest bytes a chunk bound keeps beyond what the smallest and the largest value of its chunk share. */
    public static final int MIN_BOUND_BYTES = 1;

    /** The most bytes a chunk bound keeps beyond what the smallest and the largest value of its chunk share. */
    public static final int MAX_BOUND_BYTES = 256;

    /** The bound length that a writer uses unless it is told otherwise. It is a heuristic and was not tuned. */
    public static final int DEFAULT_BOUND_BYTES = 64;

    public ChunkRangeOptions {
        if (boundBytes < MIN_BOUND_BYTES || boundBytes > MAX_BOUND_BYTES) {
            throw new IllegalArgumentException(
                "boundBytes must be in [" + MIN_BOUND_BYTES + ", " + MAX_BOUND_BYTES + "], got " + boundBytes
            );
        }
    }

    /** The default bound length, with the skip region on or off. */
    public static ChunkRangeOptions of(boolean enabled) {
        return new ChunkRangeOptions(enabled, DEFAULT_BOUND_BYTES);
    }

    public ChunkRangeOptions withEnabled(boolean enabled) {
        return new ChunkRangeOptions(enabled, boundBytes);
    }
}
