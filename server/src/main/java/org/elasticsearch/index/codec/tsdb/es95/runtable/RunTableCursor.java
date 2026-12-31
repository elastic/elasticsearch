/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.es95.runtable;

import org.apache.lucene.util.LongValues;
import org.elasticsearch.core.Nullable;

/**
 * Maps a doc to the run that contains it, given the strictly increasing first doc of every run, and
 * remembers the current run.
 *
 * <p>Seeking is cheap for the access patterns of doc values iteration: a target in the current or the next
 * run costs O(1), so a forward scan across run boundaries stays amortized O(1); a longer forward jump is a
 * binary search, O(log numRuns); a backward target restarts the search from run 0.
 *
 * <p>Given the {@link MonotonicBlocks} of the column, a seek reads {@code startDoc[]} only inside the blocks
 * that can hold the target's run. That is what lets a prefetch fetch those blocks instead of the column.
 */
final class RunTableCursor {

    private static final int UNKNOWN = -1;

    private final LongValues startDocs;
    private final int numRuns;
    private final int maxDoc;
    @Nullable
    private final MonotonicBlocks blocks;

    private int currentRun = 0;
    /** First doc of the current run. Run 0 starts at doc 0, so it is known without a read. */
    private int currentStart = 0;
    /** First doc of the run after the current one, {@code maxDoc} after the last run, or {@link #UNKNOWN}. */
    private int currentEnd = UNKNOWN;

    RunTableCursor(final LongValues startDocs, int numRuns, int maxDoc) {
        this(startDocs, numRuns, maxDoc, null);
    }

    /**
     * @param blocks bounds that confine every seek to part of {@code startDocs}; {@code null} lets a seek read
     *               any of it
     */
    RunTableCursor(final LongValues startDocs, int numRuns, int maxDoc, @Nullable final MonotonicBlocks blocks) {
        this.startDocs = startDocs;
        this.numRuns = numRuns;
        this.maxDoc = maxDoc;
        this.blocks = blocks;
    }

    /** The run the cursor is on. */
    int run() {
        return currentRun;
    }

    int numRuns() {
        return numRuns;
    }

    /** The first doc of {@code run}. */
    int startDoc(int run) {
        return run == currentRun ? currentStart : (int) startDocs.get(run);
    }

    /** Moves the cursor to {@code run} without a search. */
    void positionOn(int run) {
        currentStart = startDoc(run);
        currentRun = run;
        currentEnd = UNKNOWN;
    }

    /** Moves the cursor to the run that contains {@code target}. */
    void seekDoc(int target) {
        assert target >= 0 && target < maxDoc : "target " + target + " out of range [0, " + maxDoc + ")";
        if (target < currentStart) {
            currentRun = 0;
            currentStart = 0;
            currentEnd = UNKNOWN;
        } else if (currentEnd != UNKNOWN && target < currentEnd) {
            return;
        }
        // The run is the last one of [lo, hi] that starts at or before target. Run lo does: it is the current run,
        // or the first run of a block that starts at or before target.
        int lo = currentRun;
        int loStart = currentStart;
        int hi = numRuns - 1;
        int hiEnd = maxDoc;
        if (blocks != null) {
            final int firstRun = (int) blocks.firstIndex(target);
            if (firstRun > lo) {
                lo = firstRun;
                loStart = UNKNOWN;
            }
            final int lastRun = (int) blocks.lastIndex(target);
            if (lastRun < hi) {
                hi = lastRun;
                hiEnd = UNKNOWN;
            }
        }
        // A forward scan mostly lands in the current run or the one after it.
        for (int step = 0; step < 2 && lo == currentRun + step && lo < hi; step++) {
            final int next = (int) startDocs.get(lo + 1);
            if (target < next) {
                hi = lo;
                hiEnd = next;
            } else {
                lo++;
                loStart = next;
            }
        }
        while (lo < hi) {
            final int mid = (lo + hi + 1) >>> 1;
            final int midStart = (int) startDocs.get(mid);
            if (midStart <= target) {
                lo = mid;
                loStart = midStart;
            } else {
                hi = mid - 1;
                hiEnd = midStart;
            }
        }
        currentRun = lo;
        currentStart = loStart == UNKNOWN ? (int) startDocs.get(lo) : loStart;
        currentEnd = hiEnd;
    }
}
