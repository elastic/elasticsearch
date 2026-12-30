/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.ByteRangeCoalescer.ByteRange;
import org.elasticsearch.xpack.esql.datasources.ByteRangeCoalescer.MergedRange;

import java.util.List;

public class ByteRangeCoalescerTests extends ESTestCase {

    public void testEmptyAndSingleRange() {
        assertEquals(List.of(), ByteRangeCoalescer.mergeRanges(List.of(), 1024, 8192, false));

        ByteRange only = new ByteRange(100, 50);
        List<MergedRange> single = ByteRangeCoalescer.mergeRanges(List.of(only), 1024, 8192, true);
        assertEquals(1, single.size());
        assertEquals(new MergedRange(100, 50, List.of(only)), single.getFirst());
    }

    public void testValidation() {
        expectThrows(IllegalArgumentException.class, () -> new ByteRange(-1, 10));
        expectThrows(IllegalArgumentException.class, () -> new ByteRange(0, -1));
        expectThrows(IllegalArgumentException.class, () -> new ByteRange(Long.MAX_VALUE, 1));
        expectThrows(IllegalArgumentException.class, () -> ByteRangeCoalescer.mergeRanges(List.of(), -1, 100, false));
        expectThrows(IllegalArgumentException.class, () -> ByteRangeCoalescer.mergeRanges(List.of(), 10, -1, false));
    }

    public void testGapMergeAndMaxMergedRangeBytes() {
        List<ByteRange> unsorted = List.of(new ByteRange(300, 50), new ByteRange(0, 100), new ByteRange(150, 100));
        List<MergedRange> merged = ByteRangeCoalescer.mergeRanges(unsorted, 100, 1024, false);
        assertEquals(1, merged.size());
        assertEquals(0L, merged.getFirst().offset());
        assertEquals(350L, merged.getFirst().length());
        assertEquals(3, merged.getFirst().constituents().size());

        List<MergedRange> capped = ByteRangeCoalescer.mergeRanges(unsorted, 100, 250, false);
        assertEquals(2, capped.size());
        assertEquals(0L, capped.get(0).offset());
        assertEquals(250L, capped.get(0).length());
        assertEquals(300L, capped.get(1).offset());
        assertEquals(50L, capped.get(1).length());
    }

    public void testBoundWasteToUseful() {
        List<ByteRange> gapEqualsUseful = List.of(new ByteRange(0, 100), new ByteRange(200, 100));
        assertEquals(1, ByteRangeCoalescer.mergeRanges(gapEqualsUseful, 1024, 8192, true).size());

        List<ByteRange> gapOverUseful = List.of(new ByteRange(0, 100), new ByteRange(201, 100));
        assertEquals(2, ByteRangeCoalescer.mergeRanges(gapOverUseful, 1024, 8192, true).size());
        assertEquals(1, ByteRangeCoalescer.mergeRanges(gapOverUseful, 1024, 8192, false).size());

        // Overlapping constituents must not double-count useful bytes.
        List<ByteRange> overlapThenGap = List.of(new ByteRange(0, 100), new ByteRange(50, 100), new ByteRange(301, 50));
        List<MergedRange> mergedOverlap = ByteRangeCoalescer.mergeRanges(overlapThenGap, 1024, 8192, true);
        assertEquals(2, mergedOverlap.size());
        assertEquals(0L, mergedOverlap.get(0).offset());
        assertEquals(150L, mergedOverlap.get(0).length());
        assertEquals(301L, mergedOverlap.get(1).offset());
    }

    public void testOversizedSingleConstituentIsNotDroppedOrSplit() {
        ByteRange oversized = new ByteRange(0, 10_000);
        ByteRange next = new ByteRange(10_000, 10);
        List<MergedRange> merged = ByteRangeCoalescer.mergeRanges(List.of(oversized, next), 0, 1024, false);
        assertEquals(2, merged.size());
        assertEquals(oversized, merged.get(0).constituents().getFirst());
        assertEquals(10_000L, merged.get(0).length());
        assertEquals(next, merged.get(1).constituents().getFirst());
    }
}
