/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.test.ESTestCase;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class SkipEligibilityTests extends ESTestCase {

    public void testARegionIsKeptOnlyWithEnoughEntriesAndLittleOverlap() {
        final int enough = between(SkipEligibility.DEFAULT.minEntriesToKeep(), 1000);
        assertEquals(SkipEligibility.Verdict.KEEP, SkipEligibility.DEFAULT.decide(enough, SkipEligibility.DEFAULT.maxScoreToKeep()));
        assertEquals(
            SkipEligibility.Verdict.REJECT,
            SkipEligibility.DEFAULT.decide(enough, Math.nextUp(SkipEligibility.DEFAULT.maxScoreToKeep()))
        );
        assertEquals(SkipEligibility.Verdict.UNDECIDED, SkipEligibility.DEFAULT.decide(SkipEligibility.DEFAULT.minEntriesToKeep() - 1, 0));
    }

    public void testAColumnWithEnoughEntriesToKeepIsNeverLeftUndecided() {
        final int enough = between(SkipEligibility.DEFAULT.minEntriesToKeep(), 1000);
        assertNotEquals(SkipEligibility.Verdict.UNDECIDED, SkipEligibility.DEFAULT.decide(enough, randomDoubleBetween(0, 1, true)));
    }

    public void testARejectionNeedsEnoughEntriesAndNearlyTotalOverlap() {
        final int enough = between(SkipEligibility.DEFAULT.minEntriesToReject(), SkipEligibility.DEFAULT.minEntriesToKeep() - 1);
        assertEquals(SkipEligibility.Verdict.REJECT, SkipEligibility.DEFAULT.decide(enough, SkipEligibility.DEFAULT.minScoreToReject()));
        assertEquals(
            SkipEligibility.Verdict.UNDECIDED,
            SkipEligibility.DEFAULT.decide(enough, Math.nextDown(SkipEligibility.DEFAULT.minScoreToReject()))
        );
        assertEquals(
            SkipEligibility.Verdict.UNDECIDED,
            SkipEligibility.DEFAULT.decide(SkipEligibility.DEFAULT.minEntriesToReject() - 1, 1)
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
        assertEquals(1.0 / entries, SkipEligibility.DEFAULT.score(lowers, uppers, probes, entries), 1e-12);
    }

    public void testASampleTakesOneEntryFromEachRunOfTheColumn() {
        final int entries = between(1, 100_000);
        final int samples = between(1, entries);
        final double shift = randomFrom(0.0, 0.5);
        for (int sample = 0; sample < samples; sample++) {
            final long start = (long) sample * entries / samples;
            final long end = (long) (sample + 1) * entries / samples;
            final int entry = SkipEligibility.sampled(sample, samples, entries, shift);
            assertTrue("sample " + sample + " took " + entry + " outside [" + start + ", " + end + ")", entry >= start && entry < end);
        }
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
        assertEquals(1.0, SkipEligibility.DEFAULT.score(lowers, uppers, probes, entries), 0);
    }

    public void testAnEntryWithoutValuesContainsNothingAndDrawsNoValue() {
        final byte[][] lowers = { bytes(0, "a"), null };
        final byte[][] uppers = { bytes(0, "c"), null };
        final byte[][] probes = { bytes(0, "b"), null };
        assertEquals(0.5, SkipEligibility.DEFAULT.score(lowers, uppers, probes, 2), 0);
        assertEquals(1.0, SkipEligibility.DEFAULT.score(new byte[3][], new byte[3][], new byte[3][], 3), 0);
    }

    public void testAColumnThatCannotReachFourChunksIsNotCaptured() {
        final ChunkBounds chunks = new ChunkBounds(1000, 1_000_000);
        assertFalse(SkipEligibility.DEFAULT.canAssess(0, 0, chunks, 128));
        assertFalse(SkipEligibility.DEFAULT.canAssess(1000, 2, chunks, 128));
        assertTrue(SkipEligibility.DEFAULT.canAssess(1000, 2000, chunks, 128));
        assertFalse(SkipEligibility.DEFAULT.canAssess(5, 1, new ChunkBounds(1000, 1_000_000), 128));
    }

    public void testTheValueBoundCountsTowardsTheChunksAColumnCanReach() {
        final ChunkBounds chunks = new ChunkBounds(1 << 20, 1000);
        assertFalse(SkipEligibility.DEFAULT.canAssess(2000, 1, chunks, 100));
        assertTrue(SkipEligibility.DEFAULT.canAssess(1_000_000, 1, chunks, 100));
        assertTrue(SkipEligibility.DEFAULT.canAssess(10, 1, new ChunkBounds(1 << 20, 64), 128));
    }

    public void testTheBoundDoesNotOverflow() {
        assertEquals(Long.MAX_VALUE, SkipEligibility.maxEntries(Long.MAX_VALUE, Integer.MAX_VALUE, new ChunkBounds(1, 1), 1));
    }

    public void testExamples() {
        assertExample(
            new int[] { 100, 200, 300, 400, 500, 600, 700, 800 },
            new int[] { 199, 299, 399, 499, 599, 699, 799, 899 },
            new int[] { 150, 250, 350, 450, 550, 650, 750, 850 },
            0.125,
            SkipEligibility.Verdict.KEEP
        );
        assertExample(
            new int[] { 100, 190, 280, 370, 460, 550, 640, 730 },
            new int[] { 300, 390, 480, 570, 660, 750, 840, 930 },
            new int[] { 200, 290, 380, 470, 560, 650, 740, 830 },
            22.0 / 64,
            SkipEligibility.Verdict.KEEP
        );
        assertExample(
            new int[] { 100, 110, 120, 130, 140, 150, 160, 170 },
            new int[] { 900, 910, 920, 930, 940, 950, 960, 970 },
            new int[] { 500, 501, 502, 503, 504, 505, 506, 507 },
            1.0,
            SkipEligibility.Verdict.REJECT
        );
    }

    public void testEndsAreInclusive() {
        final byte[][] lowers = { number(100), number(200) };
        final byte[][] uppers = { number(200), number(300) };
        final byte[][] probes = { number(200), number(250) };
        assertEquals(0.75, SkipEligibility.DEFAULT.score(lowers, uppers, probes, 2), 0);
    }

    public void testBytesCompareUnsigned() {
        final byte[][] lowers = { { 0x10 }, { (byte) 0x80 } };
        final byte[][] uppers = { { (byte) 0xFF }, { (byte) 0x9F } };
        final byte[][] probes = { { 0x40 }, { (byte) 0x90 } };
        assertEquals(0.75, SkipEligibility.DEFAULT.score(lowers, uppers, probes, 2), 0);
    }

    public void testMoreEntriesThanAreScored() {
        final int entries = between(SkipEligibility.MAX_SCORED_ENTRIES + 1, 5000);
        final byte[][] lowers = new byte[entries][];
        final byte[][] uppers = new byte[entries][];
        final byte[][] probes = new byte[entries][];
        for (int e = 0; e < entries; e++) {
            lowers[e] = bytes(0, "a");
            uppers[e] = bytes(0, "c");
            probes[e] = bytes(0, "b");
        }
        assertEquals(1.0, SkipEligibility.DEFAULT.score(lowers, uppers, probes, entries), 0);
        for (int e = 0; e < entries; e++) {
            lowers[e] = bytes(e, "a");
            uppers[e] = bytes(e, "c");
            probes[e] = bytes(e, "b");
        }
        final double apart = SkipEligibility.DEFAULT.score(lowers, uppers, probes, entries);
        assertThat(apart, lessThanOrEqualTo(1.0 / SkipEligibility.MAX_SCORED_ENTRIES));
        assertEquals(apart, SkipEligibility.DEFAULT.score(lowers, uppers, probes, entries), 0);
    }

    public void testSettingsOutsideTheirRangesAreRejected() {
        final SkipEligibility d = SkipEligibility.DEFAULT;
        assertRejected(
            "sampleSize must be in [1, 4096], got 0",
            () -> new SkipEligibility(0, d.minEntriesToKeep(), d.maxScoreToKeep(), d.minEntriesToReject(), d.minScoreToReject())
        );
        assertRejected(
            "sampleSize must be in [1, 4096], got 4097",
            () -> new SkipEligibility(4097, d.minEntriesToKeep(), d.maxScoreToKeep(), d.minEntriesToReject(), d.minScoreToReject())
        );
        assertRejected(
            "minEntriesToReject must be at least 1, got 0",
            () -> new SkipEligibility(d.sampleSize(), d.minEntriesToKeep(), d.maxScoreToKeep(), 0, d.minScoreToReject())
        );
        assertRejected(
            "minEntriesToKeep [3] must not be below minEntriesToReject [4]",
            () -> new SkipEligibility(d.sampleSize(), 3, d.maxScoreToKeep(), 4, d.minScoreToReject())
        );
        assertRejected(
            "maxScoreToKeep must be in [0, 1], got 1.5",
            () -> new SkipEligibility(d.sampleSize(), d.minEntriesToKeep(), 1.5, d.minEntriesToReject(), d.minScoreToReject())
        );
        assertRejected(
            "minScoreToReject must be in [0, 1], got NaN",
            () -> new SkipEligibility(d.sampleSize(), d.minEntriesToKeep(), d.maxScoreToKeep(), d.minEntriesToReject(), Double.NaN)
        );
        assertRejected(
            "maxScoreToKeep [0.95] must not exceed minScoreToReject [0.9]",
            () -> new SkipEligibility(d.sampleSize(), d.minEntriesToKeep(), 0.95, d.minEntriesToReject(), d.minScoreToReject())
        );
    }

    public void testSettingsAtTheEdgesOfTheirRangesAreAccepted() {
        assertNotNull(new SkipEligibility(SkipEligibility.MIN_SAMPLE_SIZE, 1, 0, 1, 0));
        assertNotNull(new SkipEligibility(SkipEligibility.MAX_SAMPLE_SIZE, Integer.MAX_VALUE, 1, 1, 1));
    }

    private static void assertRejected(String message, ThrowingRunnable construct) {
        assertEquals(message, expectThrows(IllegalArgumentException.class, construct).getMessage());
    }

    private static void assertExample(int[] lowers, int[] uppers, int[] probes, double score, SkipEligibility.Verdict verdict) {
        final byte[][] lower = numbers(lowers);
        final byte[][] upper = numbers(uppers);
        final byte[][] probe = numbers(probes);
        assertEquals(score, SkipEligibility.DEFAULT.score(lower, upper, probe, lowers.length), 0);
        assertEquals(verdict, SkipEligibility.DEFAULT.assess(lowers.length, lower, upper, probe));
    }

    private static byte[][] numbers(int... values) {
        final byte[][] bytes = new byte[values.length][];
        for (int i = 0; i < values.length; i++) {
            bytes[i] = number(values[i]);
        }
        return bytes;
    }

    private static byte[] number(int value) {
        return Integer.toString(value).getBytes(UTF_8);
    }

    private static byte[] bytes(int group, String suffix) {
        return (String.format(java.util.Locale.ROOT, "%06d", group) + suffix).getBytes(UTF_8);
    }
}
