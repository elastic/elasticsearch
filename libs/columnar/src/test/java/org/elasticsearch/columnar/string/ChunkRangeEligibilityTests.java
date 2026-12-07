/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.elasticsearch.test.ESTestCase;

import static java.nio.charset.StandardCharsets.UTF_8;

public class ChunkRangeEligibilityTests extends ESTestCase {

    public void testARegionIsKeptOnlyWithEnoughEntriesAndLittleOverlap() {
        final int enough = between(ChunkRangeEligibility.MIN_ENTRIES_TO_KEEP, 1000);
        assertEquals(ChunkRangeEligibility.Verdict.KEEP, ChunkRangeEligibility.decide(enough, ChunkRangeEligibility.MAX_OVERLAP_TO_KEEP));
        assertEquals(
            ChunkRangeEligibility.Verdict.REJECT,
            ChunkRangeEligibility.decide(enough, Math.nextUp(ChunkRangeEligibility.MAX_OVERLAP_TO_KEEP))
        );
        assertEquals(
            ChunkRangeEligibility.Verdict.UNDECIDED,
            ChunkRangeEligibility.decide(ChunkRangeEligibility.MIN_ENTRIES_TO_KEEP - 1, 0)
        );
    }

    public void testAColumnWithEnoughEntriesToKeepIsNeverLeftUndecided() {
        final int enough = between(ChunkRangeEligibility.MIN_ENTRIES_TO_KEEP, 1000);
        assertNotEquals(ChunkRangeEligibility.Verdict.UNDECIDED, ChunkRangeEligibility.decide(enough, randomDoubleBetween(0, 1, true)));
    }

    public void testARejectionNeedsEnoughEntriesAndNearlyTotalOverlap() {
        final int enough = between(ChunkRangeEligibility.MIN_ENTRIES_TO_REJECT, ChunkRangeEligibility.MIN_ENTRIES_TO_KEEP - 1);
        assertEquals(
            ChunkRangeEligibility.Verdict.REJECT,
            ChunkRangeEligibility.decide(enough, ChunkRangeEligibility.MIN_OVERLAP_TO_REJECT)
        );
        assertEquals(
            ChunkRangeEligibility.Verdict.UNDECIDED,
            ChunkRangeEligibility.decide(enough, Math.nextDown(ChunkRangeEligibility.MIN_OVERLAP_TO_REJECT))
        );
        assertEquals(
            ChunkRangeEligibility.Verdict.UNDECIDED,
            ChunkRangeEligibility.decide(ChunkRangeEligibility.MIN_ENTRIES_TO_REJECT - 1, 1)
        );
    }

    public void testEntriesApartOverlapOnlyThemselves() {
        final int entries = between(2, 600);
        final byte[][] lowers = new byte[entries][];
        final byte[][] uppers = new byte[entries][];
        final byte[][] probes = new byte[entries][];
        for (int e = 0; e < entries; e++) {
            lowers[e] = bytes(e, "a");
            uppers[e] = bytes(e, "c");
            probes[e] = bytes(e, "b");
        }
        assertEquals(1.0 / entries, ChunkRangeEligibility.overlapFraction(lowers, uppers, probes, entries), 1e-12);
    }

    public void testEntriesOverTheSameRangeOverlapEntirely() {
        final int entries = between(1, 600);
        final byte[][] lowers = new byte[entries][];
        final byte[][] uppers = new byte[entries][];
        final byte[][] probes = new byte[entries][];
        for (int e = 0; e < entries; e++) {
            lowers[e] = bytes(0, "a");
            uppers[e] = randomBoolean() ? null : bytes(0, "c");
            probes[e] = bytes(0, "b");
        }
        assertEquals(1.0, ChunkRangeEligibility.overlapFraction(lowers, uppers, probes, entries), 0);
    }

    public void testAnEntryWithoutValuesContainsNothingAndDrawsNoValue() {
        final byte[][] lowers = { bytes(0, "a"), null };
        final byte[][] uppers = { bytes(0, "c"), null };
        final byte[][] probes = { bytes(0, "b"), null };
        assertEquals(0.5, ChunkRangeEligibility.overlapFraction(lowers, uppers, probes, 2), 0);
        assertEquals(1.0, ChunkRangeEligibility.overlapFraction(new byte[3][], new byte[3][], new byte[3][], 3), 0);
    }

    private static byte[] bytes(int group, String suffix) {
        return (String.format(java.util.Locale.ROOT, "%06d", group) + suffix).getBytes(UTF_8);
    }
}
