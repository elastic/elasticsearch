/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Pure byte-range coalescing logic for columnar format readers, placed in {@code esql} so
 * sibling format plugins can share it without creating cross-plugin dependencies. Currently used
 * by Parquet's {@code CoalescedRangeReader}.
 */
public final class ByteRangeCoalescer {

    private ByteRangeCoalescer() {}

    /**
     * A byte range within a file: {@code [offset, offset + length)}.
     */
    public record ByteRange(long offset, long length) implements Comparable<ByteRange> {
        public ByteRange {
            if (offset < 0) {
                throw new IllegalArgumentException("offset must be non-negative, got: " + offset);
            }
            if (length < 0) {
                throw new IllegalArgumentException("length must be non-negative, got: " + length);
            }
            if (offset > Long.MAX_VALUE - length) {
                throw new IllegalArgumentException("range end overflows a long: offset [" + offset + "], length [" + length + "]");
            }
        }

        @Override
        public int compareTo(ByteRange other) {
            return Long.compare(this.offset, other.offset);
        }

        /**
         * Exclusive end offset ({@code offset + length}).
         */
        public long end() {
            return offset + length;
        }
    }

    /**
     * A merged range that covers one or more original {@link ByteRange}s.
     */
    public record MergedRange(long offset, long length, List<ByteRange> constituents) {}

    /**
     * Sorts {@code ranges} by offset and merges adjacent or overlapping ranges whose gap is within
     * threshold without extending a multi-constituent merged range beyond {@code maxMergedRangeBytes}.
     * Constituents are never split, so a single constituent may exceed {@code maxMergedRangeBytes}.
     *
     * <p>When {@code boundWasteToUseful} is {@code true}, two ranges merge only if the gap is at
     * most the remaining waste budget (unique useful bytes minus holes already in the merged range,
     * and at most {@code maxCoalesceGap}), so wasted bytes stay at most the useful bytes. Overlapping
     * constituents count once.
     */
    public static List<MergedRange> mergeRanges(
        List<ByteRange> ranges,
        long maxCoalesceGap,
        long maxMergedRangeBytes,
        boolean boundWasteToUseful
    ) {
        if (maxCoalesceGap < 0) {
            throw new IllegalArgumentException("maxCoalesceGap must be non-negative, got: " + maxCoalesceGap);
        }
        if (maxMergedRangeBytes < 0) {
            throw new IllegalArgumentException("maxMergedRangeBytes must be non-negative, got: " + maxMergedRangeBytes);
        }
        if (ranges.isEmpty()) {
            return List.of();
        }
        if (ranges.size() == 1) {
            ByteRange only = ranges.getFirst();
            return List.of(new MergedRange(only.offset(), only.length(), List.of(only)));
        }

        List<ByteRange> sorted = new ArrayList<>(ranges);
        sorted.sort(Comparator.comparingLong(ByteRange::offset));

        List<MergedRange> result = new ArrayList<>();
        long groupStart = sorted.getFirst().offset();
        long groupEnd = sorted.getFirst().end();
        long usefulBytes = sorted.getFirst().length();
        List<ByteRange> constituents = new ArrayList<>();
        constituents.add(sorted.getFirst());

        for (int i = 1; i < sorted.size(); i++) {
            ByteRange current = sorted.get(i);
            long prevEnd = groupEnd;
            long mergedEnd = Math.max(groupEnd, current.end());
            long gap = current.offset() - groupEnd;
            // Remaining waste budget: useful so far minus holes already in the group.
            // Capping at usefulBytes itself would admit a 1+2+...+(n-1) chain.
            long wasteBytes = (groupEnd - groupStart) - usefulBytes;
            long remainingWaste = Math.max(0L, usefulBytes - wasteBytes);
            long allowedGap = boundWasteToUseful ? Math.min(maxCoalesceGap, remainingWaste) : maxCoalesceGap;
            if (gap <= allowedGap && (mergedEnd - groupStart <= maxMergedRangeBytes || current.offset() == groupStart)) {
                groupEnd = mergedEnd;
                // Overlaps must not inflate usefulBytes: two [0,100)+[50,150) cover 150, not 200.
                usefulBytes += gap < 0 ? Math.max(0L, current.end() - prevEnd) : current.length();
                constituents.add(current);
            } else {
                result.add(new MergedRange(groupStart, groupEnd - groupStart, List.copyOf(constituents)));
                groupStart = current.offset();
                groupEnd = current.end();
                usefulBytes = current.length();
                constituents.clear();
                constituents.add(current);
            }
        }
        result.add(new MergedRange(groupStart, groupEnd - groupStart, List.copyOf(constituents)));
        return result;
    }
}
