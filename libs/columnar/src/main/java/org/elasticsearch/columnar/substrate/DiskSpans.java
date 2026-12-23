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
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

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
        SKIP,
        /** The term states of indexed columns. */
        TERMS,
        /** The postings of indexed columns, which sit in the files of a postings format rather than in a file of the column. */
        POSTINGS
    }

    /** The bytes from {@code start} up to, but not including, {@code end}. */
    private record Range(long start, long end) {}

    /** The ranges of one file, which count the bytes that they hold between them once. */
    private static final class FileRanges {
        private final List<Range> ranges = new ArrayList<>();

        void add(long offset, long length) {
            ranges.add(new Range(offset, offset + length));
        }

        long coveredBytes() {
            ranges.sort(Comparator.comparingLong(Range::start));
            long total = 0;
            long coveredUpTo = Long.MIN_VALUE;
            for (Range range : ranges) {
                final long start = Math.max(range.start(), coveredUpTo);
                if (range.end() > start) {
                    total += range.end() - start;
                    coveredUpTo = range.end();
                }
            }
            return total;
        }
    }

    private final Map<File, FileRanges> files = new EnumMap<>(File.class);
    private boolean complete = true;

    /**
     * Adds the range {@code [offset, offset + length)} of {@code file}. A {@code length} that is
     * {@link FormatVersion#UNKNOWN_LENGTH}, as when the metadata is of a version that does not record it, leaves the total
     * incomplete.
     */
    public void add(File file, long offset, long length) {
        if (length < 0) {
            complete = false;
        } else if (length > 0) {
            files.computeIfAbsent(file, f -> new FileRanges()).add(offset, length);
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
        final FileRanges ranges = files.get(file);
        return ranges == null ? 0 : ranges.coveredBytes();
    }
}
