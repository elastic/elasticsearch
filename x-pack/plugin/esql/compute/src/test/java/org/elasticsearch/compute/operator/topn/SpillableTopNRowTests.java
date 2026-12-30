/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.tests.util.RamUsageTester;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The row of a value run: what it charges on top of a {@link TopNRow}, and how it takes the place of one.
 */
public class SpillableTopNRowTests extends ESTestCase {

    /**
     * The pointer is what the row adds to a {@link TopNRow}, which {@link TopNRowTests} holds to its size.
     */
    public void testRamBytesUsed() {
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        TopNRow plain = new TopNRow(breaker, 64, 128);
        SpillableTopNRow row = new SpillableTopNRow(breaker, 64, 128);
        long expected = RamUsageTester.ramUsed(row);
        // The breaker is shared infrastructure so we don't count it but RamUsageTester does
        expected -= RamUsageTester.ramUsed(breaker);
        expected -= RamUsageTester.ramUsed("topn");
        assertThat(row.ramBytesUsed(), equalTo(expected));
        assertThat(row.ramBytesUsed(), equalTo(plain.ramBytesUsed() + SpillableTopNRow.EXTRA_SHALLOW_SIZE));
        assertThat(SpillableTopNRow.EXTRA_SHALLOW_SIZE, equalTo(24L));
    }

    public void testChargesAndReleasesWhatItUses() {
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(1));
        SpillableTopNRow row = new SpillableTopNRow(breaker, between(0, 64), between(0, 256));
        assertThat(breaker.getUsed(), equalTo(row.ramBytesUsed()));
        // the builder goes to a segment, the row is evicted and reused
        row.values.close();
        row.values = null;
        assertThat(breaker.getUsed(), equalTo(row.ramBytesUsed()));
        row.clear();
        row.ensureValues(between(0, 256));
        assertThat(breaker.getUsed(), equalTo(row.ramBytesUsed()));
        row.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A row in the heap becomes spillable in its slot: the new row takes the old one's builders and charge and adds the
     * pointer's, and the old one is dropped without a close.
     */
    public void testTakesOverAResidentRow() {
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(1));
        TopNRow resident = new TopNRow(breaker, 16, 64);
        resident.keys.append(randomByte());
        resident.values.append(randomByte());
        resident.contributed = randomBoolean();
        long residentBytes = breaker.getUsed();
        assertThat(residentBytes, equalTo(resident.ramBytesUsed()));

        SpillableTopNRow row = new SpillableTopNRow(resident);
        assertThat(row.keys, sameInstance(resident.keys));
        assertThat(row.values, sameInstance(resident.values));
        assertThat(row.contributed, equalTo(resident.contributed));
        assertThat(row.compareTo(resident), equalTo(0));
        assertFalse(row.spilled());
        assertThat(breaker.getUsed(), equalTo(residentBytes + SpillableTopNRow.EXTRA_SHALLOW_SIZE));
        assertThat(breaker.getUsed(), equalTo(row.ramBytesUsed()));
        row.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * The breaker refuses the pointer's bytes: nothing was taken, and the resident row is whole and still the one to close.
     */
    public void testARefusedTakeOverLeavesTheResidentRow() {
        long residentBytes = new TopNRow(NoopCircuitBreaker.INSTANCE, 16, 64).ramBytesUsed();
        CircuitBreaker breaker = new LimitedBreaker(
            CircuitBreaker.REQUEST,
            ByteSizeValue.ofBytes(residentBytes + SpillableTopNRow.EXTRA_SHALLOW_SIZE - 1)
        );
        TopNRow resident = new TopNRow(breaker, 16, 64);
        assertThat(breaker.getUsed(), equalTo(residentBytes));
        expectThrows(CircuitBreakingException.class, () -> new SpillableTopNRow(resident));
        assertThat(breaker.getUsed(), equalTo(residentBytes));
        resident.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * The breaker refuses a new row at any of its allocations: whatever was charged goes back.
     */
    public void testARefusedRowChargesNothing() {
        long rowBytes = new SpillableTopNRow(NoopCircuitBreaker.INSTANCE, 16, 64).ramBytesUsed();
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofBytes(between(0, (int) rowBytes - 1)));
        expectThrows(CircuitBreakingException.class, () -> new SpillableTopNRow(breaker, 16, 64));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testClearKeepsTheAppendGeneration() {
        SpillableTopNRow row = new SpillableTopNRow(NoopCircuitBreaker.INSTANCE, 0, 0);
        row.values.close();
        row.values = null;
        row.valueSegment = 3;
        row.valueOffset = 42;
        row.valueLength = 7;
        row.appendGeneration = 5;
        assertTrue(row.spilled());
        assertTrue(SpillableTopNRow.spilled(row));
        row.clear();
        assertFalse(row.spilled());
        assertThat(row.values, nullValue());
        assertThat("no two appends of one row share a number", row.appendGeneration, equalTo(5));
        row.close();
    }
}
