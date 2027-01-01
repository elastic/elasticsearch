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
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class DiskSpansTests extends ESTestCase {

    private record Range(long offset, long length) {}

    public void testNothingAddedCoversNothing() {
        final DiskSpans spans = new DiskSpans();
        assertTrue(spans.isComplete());
        for (DiskSpans.File file : DiskSpans.File.values()) {
            assertThat(spans.bytes(file), equalTo(0L));
        }
    }

    public void testZeroLengthRangesCoverNothing() {
        final DiskSpans spans = new DiskSpans();
        spans.add(DiskSpans.File.DATA, 5, 0);
        spans.add(DiskSpans.File.DATA, 0, 0);
        assertTrue(spans.isComplete());
        assertThat(spans.bytes(DiskSpans.File.DATA), equalTo(0L));
    }

    public void testRangesThatTouchAddUp() {
        final DiskSpans spans = new DiskSpans();
        spans.add(DiskSpans.File.DATA, 10, 10);
        spans.add(DiskSpans.File.DATA, 0, 10);
        spans.add(DiskSpans.File.DATA, 20, 5);
        assertThat(spans.bytes(DiskSpans.File.DATA), equalTo(25L));
    }

    public void testRangesWithAGapDoNotCountIt() {
        final DiskSpans spans = new DiskSpans();
        spans.add(DiskSpans.File.DATA, 0, 10);
        spans.add(DiskSpans.File.DATA, 11, 10);
        assertThat(spans.bytes(DiskSpans.File.DATA), equalTo(20L));
    }

    public void testARangeInsideAnotherAddsNothing() {
        final DiskSpans spans = new DiskSpans();
        spans.add(DiskSpans.File.DATA, 10, 5);
        spans.add(DiskSpans.File.DATA, 0, 100);
        spans.add(DiskSpans.File.DATA, 40, 1);
        assertThat(spans.bytes(DiskSpans.File.DATA), equalTo(100L));
    }

    public void testRangesThatOverlapCountTheirUnion() {
        final DiskSpans spans = new DiskSpans();
        spans.add(DiskSpans.File.DATA, 0, 10);
        spans.add(DiskSpans.File.DATA, 5, 10);
        spans.add(DiskSpans.File.DATA, 12, 10);
        assertThat(spans.bytes(DiskSpans.File.DATA), equalTo(22L));
    }

    public void testTheSameRangeAddedTwiceCountsOnce() {
        final DiskSpans spans = new DiskSpans();
        spans.add(DiskSpans.File.NAVIGATION, 44, 26);
        spans.add(DiskSpans.File.NAVIGATION, 44, 26);
        assertThat(spans.bytes(DiskSpans.File.NAVIGATION), equalTo(26L));
    }

    public void testFilesAreCountedApart() {
        final DiskSpans spans = new DiskSpans();
        spans.add(DiskSpans.File.DATA, 0, 10);
        spans.add(DiskSpans.File.NAVIGATION, 0, 7);
        assertThat(spans.bytes(DiskSpans.File.DATA), equalTo(10L));
        assertThat(spans.bytes(DiskSpans.File.NAVIGATION), equalTo(7L));
        assertThat(spans.bytes(DiskSpans.File.SKIP), equalTo(0L));
    }

    public void testATableIsItsRange() {
        final DiskSpans spans = new DiskSpans();
        spans.add(DiskSpans.File.NAVIGATION, new MonotonicWriter.Table(44, 26, new byte[0]));
        assertThat(spans.bytes(DiskSpans.File.NAVIGATION), equalTo(26L));
    }

    public void testAnUnknownLengthLeavesTheTotalIncompleteAndAddsNothing() {
        final DiskSpans spans = new DiskSpans();
        spans.add(DiskSpans.File.DATA, 0, 10);
        spans.add(DiskSpans.File.DATA, 100, FormatVersion.UNKNOWN_LENGTH);
        assertFalse(spans.isComplete());
        assertThat(spans.bytes(DiskSpans.File.DATA), equalTo(10L));
    }

    public void testCountingTwiceGivesTheSameAnswer() {
        final DiskSpans spans = new DiskSpans();
        spans.add(DiskSpans.File.DATA, 30, 10);
        spans.add(DiskSpans.File.DATA, 0, 35);
        assertThat(spans.bytes(DiskSpans.File.DATA), equalTo(40L));
        assertThat(spans.bytes(DiskSpans.File.DATA), equalTo(40L));
        spans.add(DiskSpans.File.DATA, 100, 1);
        assertThat(spans.bytes(DiskSpans.File.DATA), equalTo(41L));
    }

    /** Whatever the ranges are and in whatever order they come, the bytes counted are those that some range holds. */
    public void testBytesMatchTheBytesSomeRangeHolds() {
        for (int iteration = 0; iteration < 200; iteration++) {
            final Map<DiskSpans.File, List<Range>> ranges = new EnumMap<>(DiskSpans.File.class);
            for (DiskSpans.File file : DiskSpans.File.values()) {
                final List<Range> fileRanges = new ArrayList<>();
                // A small file with many ranges is mostly overlap, a large one mostly gaps; both are worth having.
                final int fileSize = randomFrom(50, 500, 5000);
                for (int i = between(0, 40); i > 0; i--) {
                    final long offset = between(0, fileSize - 1);
                    fileRanges.add(new Range(offset, between(0, fileSize / 4)));
                }
                ranges.put(file, fileRanges);
            }

            final List<DiskSpans.File> order = new ArrayList<>();
            final Map<DiskSpans.File, List<Range>> shuffled = new EnumMap<>(DiskSpans.File.class);
            for (var entry : ranges.entrySet()) {
                final List<Range> copy = new ArrayList<>(entry.getValue());
                Collections.shuffle(copy, random());
                shuffled.put(entry.getKey(), copy);
                order.add(entry.getKey());
            }
            final DiskSpans spans = new DiskSpans();
            for (DiskSpans.File file : order) {
                for (Range range : shuffled.get(file)) {
                    spans.add(file, range.offset(), range.length());
                }
            }

            assertTrue(spans.isComplete());
            for (DiskSpans.File file : DiskSpans.File.values()) {
                assertThat(file.name() + " of " + ranges.get(file), spans.bytes(file), equalTo(held(ranges.get(file))));
            }
        }
    }

    /** The oracle: a bit for each byte that any range holds. */
    private static long held(List<Range> ranges) {
        final BitSet bytes = new BitSet();
        for (Range range : ranges) {
            bytes.set(Math.toIntExact(range.offset()), Math.toIntExact(range.offset() + range.length()));
        }
        return bytes.cardinality();
    }
}
