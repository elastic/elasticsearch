/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.substrate;

import org.elasticsearch.columnar.FormatVersion;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * The byte ranges of the segment files that a column's metadata locates, gathered to say how much disk the column uses.
 *
 * <p>The ranges of one column can overlap. A table's range runs from where its writer began to where it finished, and the
 * writers of several tables share a file and finish one after another, so a table written later has a range that holds the
 * bytes of the tables that finished before it. Each byte is therefore counted once, however many ranges hold it.
 */
public final class DiskSpans {

    /** The segment files whose bytes a column's metadata locates. */
    public enum File {
        DATA,
        ADDRESSING,
        LENGTHS,
        NAVIGATION,
        SKIP
    }

    private final List<List<long[]>> ranges = new ArrayList<>(File.values().length);
    private boolean complete = true;

    public DiskSpans() {
        for (int i = 0; i < File.values().length; i++) {
            ranges.add(new ArrayList<>());
        }
    }

    /**
     * Adds the range {@code [offset, offset + length)} of {@code file}. A {@code length} that is
     * {@link FormatVersion#UNKNOWN_LENGTH}, as when the metadata is of a version that does not record it, leaves the total
     * incomplete.
     */
    public void add(File file, long offset, long length) {
        if (length < 0) {
            complete = false;
        } else if (length > 0) {
            ranges.get(file.ordinal()).add(new long[] { offset, offset + length });
        }
    }

    /** Adds the range of a table. */
    public void add(File file, MonotonicWriter.Table table) {
        add(file, table.dataOffset(), table.dataLength());
    }

    /** Whether the length of every range added was known. */
    public boolean isComplete() {
        return complete;
    }

    /** The bytes of {@code file} that the ranges added hold, each counted once. */
    public long bytes(File file) {
        final List<long[]> fileRanges = ranges.get(file.ordinal());
        fileRanges.sort(Comparator.comparingLong(range -> range[0]));
        long total = 0;
        long coveredUpTo = Long.MIN_VALUE;
        for (long[] range : fileRanges) {
            final long start = Math.max(range[0], coveredUpTo);
            if (range[1] > start) {
                total += range[1] - start;
                coveredUpTo = range[1];
            }
        }
        return total;
    }
}
