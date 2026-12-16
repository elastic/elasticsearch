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

    /** Random appends and drops give the same bits as a plain list of booleans does. */
    public void testMatchesAList() {
        List<Boolean> expected = new ArrayList<>();
        try (EntryBits bits = new EntryBits(breaker)) {
            for (int step = 0; step < 300; step++) {
                int count = between(0, 64);
                long word = randomBoolean() ? randomLong() : randomFrom(0L, -1L, 1L << between(0, 63));
                bits.append(word, count);
                for (int i = 0; i < count; i++) {
                    expected.add((word >>> i & 1) != 0);
                }
                int drop = between(0, randomBoolean() ? expected.size() : Math.min(3, expected.size()));
                bits.drop(drop);
                expected.subList(0, drop).clear();
                assertEquals(expected.size(), bits.size());
                for (int i = 0; i < expected.size(); i++) {
                    assertEquals(expected.get(i), bits.get(i));
                }
            }
            assertTrue(breaker.getUsed() > 0);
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
