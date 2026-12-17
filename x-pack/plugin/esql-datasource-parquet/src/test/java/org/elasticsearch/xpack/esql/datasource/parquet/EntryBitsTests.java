/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;

public class EntryBitsTests extends ESTestCase {

    private final CircuitBreaker breaker = new LimitedBreaker("entry-bits", ByteSizeValue.ofMb(1));

    /** Random appends and drops answer every question as a plain list of booleans does. */
    public void testMatchesAList() {
        List<Boolean> expected = new ArrayList<>();
        try (EntryBits bits = new EntryBits(breaker); EntryBits other = new EntryBits(breaker)) {
            for (int step = 0; step < 300; step++) {
                int count = between(0, 64);
                long word = randomBoolean() ? randomLong() : randomFrom(0L, -1L, 1L << between(0, 63));
                bits.append(word, count);
                other.append(word, count);
                for (int i = 0; i < count; i++) {
                    expected.add((word >>> i & 1) != 0);
                }
                int drop = between(0, randomBoolean() ? expected.size() : Math.min(3, expected.size()));
                bits.drop(drop);
                other.drop(drop);
                expected.subList(0, drop).clear();
                assertEquals(expected.size(), bits.size());
                int end = between(0, expected.size());
                int from = between(0, end);
                List<Boolean> first = expected.subList(0, end);
                assertEquals((int) first.stream().filter(b -> b).count(), bits.cardinality(end));
                assertEquals(first.lastIndexOf(true), bits.lastSetBefore(end));
                int next = expected.subList(from, end).indexOf(true);
                assertEquals(next < 0 ? end : from + next, bits.nextSet(from, end));
                int[] rows = new int[end];
                bits.rowOfEach(rows, end);
                for (int i = 0; i < end; i++) {
                    assertEquals(expected.get(i), bits.get(i));
                    assertEquals(bits.cardinality(i + 1) - 1, rows[i]);
                }
                assertEquals(end, bits.firstDifference(other, end));
            }
            assertTrue(breaker.getUsed() > 0);
        }
        assertEquals(0, breaker.getUsed());
    }

    public void testFirstDifference() {
        try (EntryBits a = new EntryBits(breaker); EntryBits b = new EntryBits(breaker)) {
            int at = between(0, 199);
            // The two start at different places in their words.
            a.append(0, 37);
            a.drop(37);
            for (int i = 0; i < 200; i++) {
                a.append(i % 3 == 0 ? 1 : 0, 1);
                b.append((i % 3 == 0) != (i == at) ? 1 : 0, 1);
            }
            assertEquals(at, a.firstDifference(b, 200));
            assertEquals(at, b.firstDifference(a, 200));
            assertEquals("the difference is past the count", at, a.firstDifference(b, at));
        }
    }

    /** The difference is past the count, but in the same 64 bits. */
    public void testFirstDifferenceEndsAtTheCount() {
        try (EntryBits a = new EntryBits(breaker); EntryBits b = new EntryBits(breaker)) {
            int at = between(2, 63);
            a.append(0, 64);
            b.append(1L << at, 64);
            assertEquals(at, a.firstDifference(b, 64));
            assertEquals(at - 1, a.firstDifference(b, at - 1));
        }
    }

    /** Entries that are dropped as fast as they come are moved down in the array, so it stops growing. */
    public void testChargeSettlesWhenEntriesAreDropped() {
        try (EntryBits bits = new EntryBits(breaker)) {
            bits.append(randomLong(), 64);
            for (int i = 0; i < 100; i++) {
                bits.append(randomLong(), 64);
                bits.drop(64);
            }
            long settled = breaker.getUsed();
            for (int i = 0; i < 10_000; i++) {
                long word = randomLong();
                bits.append(word, 64);
                bits.drop(64);
                assertEquals(64, bits.size());
                assertEquals((word & 1) != 0, bits.get(0));
            }
            assertEquals(settled, breaker.getUsed());
        }
        assertEquals(0, breaker.getUsed());
    }

    public void testGrowthIsCharged() {
        CircuitBreaker limited = new LimitedBreaker("limited", ByteSizeValue.ofBytes(4096));
        try (EntryBits bits = new EntryBits(limited)) {
            expectThrows(CircuitBreakingException.class, () -> {
                while (true) {
                    bits.append(-1, 64);
                }
            });
            assertTrue(bits.size() > 0);
        }
        assertEquals(0, limited.getUsed());
    }
}
