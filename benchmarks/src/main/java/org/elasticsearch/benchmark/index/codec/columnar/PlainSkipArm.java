package org.elasticsearch.benchmark.index.codec.columnar;

import org.elasticsearch.columnar.string.AdaptivePlainSkip;

/**
 * Whether a writer collects and writes the chunk bounds of a column. The difference between the two arms is the cost of
 * the bounds.
 */
public enum PlainSkipArm {

    /** No bounds are collected. */
    OFF,
    /** Bounds are collected and written. */
    KEEP;

    /** The settings the measured write or merge uses. */
    AdaptivePlainSkip skip() {
        return AdaptivePlainSkip.of(this == KEEP);
    }
}
