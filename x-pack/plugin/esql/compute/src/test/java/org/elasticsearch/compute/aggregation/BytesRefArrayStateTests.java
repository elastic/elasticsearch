/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * Tests for {@link BytesRefArrayState}: values that grow, shrink or keep their length when overwritten, and the
 * circuit breaker accounting that goes with them.
 * <p>
 * The state's values are charged to the breaker passed to its constructor, separately from the {@code BigArrays}
 * that hold the per-group array. These tests give the state a breaker of its own so that its charge can be compared
 * exactly with the size of the live values.
 * </p>
 */
public class BytesRefArrayStateTests extends ComputeTestCase {
    private static final String LABEL = "test";

    /** The bytes the state charges for a value of {@code length} bytes: an array header plus the bytes, aligned. */
    private static long chargeFor(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length);
    }

    private static CircuitBreaker newBreaker(ByteSizeValue limit) {
        return new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, limit).withCircuitBreaking()
            .breakerService()
            .getBreaker(CircuitBreaker.REQUEST);
    }

    private BytesRefArrayState newState(CircuitBreaker breaker) {
        return new BytesRefArrayState(blockFactory().bigArrays(), breaker, LABEL);
    }

    private static long chargeFor(Map<Integer, byte[]> model) {
        long total = 0;
        for (byte[] value : model.values()) {
            total += chargeFor(value.length);
        }
        return total;
    }

    /**
     * Random sets against a model. Each group is overwritten many times with a value that is shorter, longer or the
     * same length, and after every set the breaker holds exactly the charge for the live values.
     */
    public void testRandomOverwritesMatchModelAndBreaker() {
        CircuitBreaker breaker = newBreaker(ByteSizeValue.ofMb(100));
        Map<Integer, byte[]> model = new HashMap<>();
        int maxGroup = randomIntBetween(1, 200);
        try (BytesRefArrayState state = newState(breaker)) {
            for (int i = 0; i < 3000; i++) {
                int group = randomIntBetween(0, maxGroup);
                byte[] old = model.get(group);
                int length = switch (randomIntBetween(0, 4)) {
                    case 0 -> 0;
                    case 1 -> old == null ? randomIntBetween(0, 64) : old.length; // same length, new contents
                    case 2 -> randomIntBetween(0, 5000);
                    default -> randomIntBetween(0, 64);
                };
                byte[] bytes = randomByteArrayOfLength(length);
                // Embed in a larger array so that the offset is exercised.
                byte[] padded = new byte[length + 7];
                System.arraycopy(bytes, 0, padded, 3, length);
                state.set(group, new BytesRef(padded, 3, length));
                model.put(group, bytes);
                assertThat("after set " + i, breaker.getUsed(), equalTo(chargeFor(model)));
            }
            for (int group = 0; group <= maxGroup + 3; group++) {
                byte[] expected = model.get(group);
                assertThat(state.hasValue(group), equalTo(expected != null));
                if (expected != null) {
                    assertThat(state.get(group), equalTo(new BytesRef(expected)));
                }
            }
            assertThat(breaker.getUsed(), greaterThan(0L));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A real breaker that also counts how often it is called. Breaker calls are shared across threads and are
     * comparatively expensive, so {@code set} should make at most one, and none when nothing about the charge changes.
     */
    private static final class CountingBreaker implements CircuitBreaker {
        private final CircuitBreaker delegate = newBreaker(ByteSizeValue.ofMb(100));
        final AtomicInteger calls = new AtomicInteger();

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            delegate.circuitBreak(fieldName, bytesNeeded);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            calls.incrementAndGet();
            delegate.addEstimateBytesAndMaybeBreak(bytes, label);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            calls.incrementAndGet();
            delegate.addWithoutBreaking(bytes);
        }

        @Override
        public long getUsed() {
            return delegate.getUsed();
        }

        @Override
        public long getLimit() {
            return delegate.getLimit();
        }

        @Override
        public double getOverhead() {
            return delegate.getOverhead();
        }

        @Override
        public long getTrippedCount() {
            return delegate.getTrippedCount();
        }

        @Override
        public String getName() {
            return delegate.getName();
        }

        @Override
        public Durability getDurability() {
            return delegate.getDurability();
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {
            delegate.setLimitAndOverhead(limit, overhead);
        }
    }

    /** Every {@code set} makes at most one breaker call, and none when the charge does not change. */
    public void testSetMakesAtMostOneBreakerCall() {
        CountingBreaker breaker = new CountingBreaker();
        try (BytesRefArrayState state = newState(breaker)) {
            assertThat("new group", callsFor(breaker, () -> state.set(0, new BytesRef(new byte[10]))), equalTo(1));
            assertThat("same length", callsFor(breaker, () -> state.set(0, new BytesRef(new byte[10]))), equalTo(0));
            assertThat("grow", callsFor(breaker, () -> state.set(0, new BytesRef(new byte[1000]))), equalTo(1));
            assertThat("shrink", callsFor(breaker, () -> state.set(0, new BytesRef(new byte[3]))), equalTo(1));
            assertThat("to empty", callsFor(breaker, () -> state.set(0, new BytesRef())), equalTo(1));
            assertThat("new empty group", callsFor(breaker, () -> state.set(1, new BytesRef())), equalTo(1));
            // 9 and 12 bytes are both charged as a 32 byte array, so there is nothing to tell the breaker.
            state.set(2, new BytesRef(new byte[9]));
            assertThat("same charge", callsFor(breaker, () -> state.set(2, new BytesRef(new byte[12]))), equalTo(0));
            assertThat(state.get(2).length, equalTo(12));
        }
    }

    private static int callsFor(CountingBreaker breaker, Runnable set) {
        int before = breaker.calls.get();
        set.run();
        return breaker.calls.get() - before;
    }

    /** Walks one group through each kind of overwrite and checks the charge after every step. */
    public void testGrowShrinkAndSameLengthChargeTheBreaker() {
        CircuitBreaker breaker = newBreaker(ByteSizeValue.ofMb(100));
        try (BytesRefArrayState state = newState(breaker)) {
            assertThat(breaker.getUsed(), equalTo(0L));

            state.set(0, new BytesRef(new byte[10]));
            assertThat(breaker.getUsed(), equalTo(chargeFor(10)));

            byte[] sameLength = new byte[10];
            Arrays.fill(sameLength, (byte) 7);
            state.set(0, new BytesRef(sameLength));
            assertThat("same length is overwritten in place", breaker.getUsed(), equalTo(chargeFor(10)));
            assertThat(state.get(0), equalTo(new BytesRef(sameLength)));

            state.set(0, new BytesRef(new byte[3]));
            assertThat("shrinking releases the difference", breaker.getUsed(), equalTo(chargeFor(3)));
            assertThat(state.get(0).length, equalTo(3));

            state.set(0, new BytesRef(new byte[1000]));
            assertThat("growing charges the difference", breaker.getUsed(), equalTo(chargeFor(1000)));
            assertThat(state.get(0).length, equalTo(1000));

            state.set(0, new BytesRef());
            assertThat("an empty value is still a value", breaker.getUsed(), equalTo(chargeFor(0)));
            assertTrue(state.hasValue(0));
            assertThat(state.get(0).length, equalTo(0));

            state.set(0, new BytesRef("back again"));
            assertThat(breaker.getUsed(), equalTo(chargeFor(10)));
            assertThat(state.get(0), equalTo(new BytesRef("back again")));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** The state copies what it is given, so changing the source afterwards must not change the state. */
    public void testSetCopiesTheValue() {
        CircuitBreaker breaker = newBreaker(ByteSizeValue.ofMb(100));
        try (BytesRefArrayState state = newState(breaker)) {
            byte[] source = new byte[] { 9, 1, 2, 3, 9 };
            state.set(4, new BytesRef(source, 1, 3));
            Arrays.fill(source, (byte) 0);
            assertThat(state.get(4), equalTo(new BytesRef(new byte[] { 1, 2, 3 })));

            byte[] longer = new byte[] { 5, 6, 7, 8, 9, 10 };
            state.set(4, new BytesRef(longer, 0, 6));
            Arrays.fill(longer, (byte) 0);
            assertThat(state.get(4), equalTo(new BytesRef(new byte[] { 5, 6, 7, 8, 9, 10 })));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** Groups that were never set, including ones before and between the groups that were, have no value. */
    public void testGroupsThatWereNeverSetHaveNoValue() {
        CircuitBreaker breaker = newBreaker(ByteSizeValue.ofMb(100));
        try (BytesRefArrayState state = newState(breaker)) {
            assertFalse(state.hasValue(0));
            assertFalse(state.hasValue(1000));
            state.set(5, new BytesRef("five"));
            assertFalse(state.hasValue(0));
            assertFalse(state.hasValue(4));
            assertTrue(state.hasValue(5));
            assertFalse(state.hasValue(6));
            assertFalse(state.hasValue(1000));
            assertThat(breaker.getUsed(), equalTo(chargeFor(4)));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** A new group that does not fit leaves the state as it was, and it can carry on once there is room. */
    public void testBreakerTripOnNewGroupLeavesStateUsable() {
        long limit = 4 * 1024;
        CircuitBreaker breaker = newBreaker(ByteSizeValue.ofBytes(limit));
        try (BytesRefArrayState state = newState(breaker)) {
            state.set(0, new BytesRef(new byte[100]));
            state.set(1, new BytesRef(new byte[200]));
            long before = breaker.getUsed();
            assertThat(before, equalTo(chargeFor(100) + chargeFor(200)));

            expectThrows(CircuitBreakingException.class, () -> state.set(2, new BytesRef(new byte[(int) limit])));
            assertThat("a failed set must not charge the breaker", breaker.getUsed(), equalTo(before));
            assertFalse(state.hasValue(2));
            assertThat(state.get(0).length, equalTo(100));
            assertThat(state.get(1).length, equalTo(200));

            state.set(2, new BytesRef(new byte[50]));
            assertThat(breaker.getUsed(), equalTo(before + chargeFor(50)));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A value that cannot grow keeps its old bytes and its old charge. Releasing the old value before the new one
     * is allocated would leave the old array live but uncharged.
     */
    public void testBreakerTripWhenAValueGrowsKeepsTheOldValueAndCharge() {
        long limit = 4 * 1024;
        CircuitBreaker breaker = newBreaker(ByteSizeValue.ofBytes(limit));
        try (BytesRefArrayState state = newState(breaker)) {
            byte[] original = randomByteArrayOfLength(10);
            state.set(0, new BytesRef(original));
            state.set(1, new BytesRef(new byte[1000]));
            long before = breaker.getUsed();

            expectThrows(CircuitBreakingException.class, () -> state.set(0, new BytesRef(new byte[(int) limit])));
            assertThat("old value is still there", state.get(0), equalTo(new BytesRef(original)));
            assertThat("old value is still charged", breaker.getUsed(), equalTo(before));

            // The failed grow must not have disturbed the state's own accounting either.
            state.set(0, new BytesRef(new byte[100]));
            assertThat(breaker.getUsed(), equalTo(chargeFor(100) + chargeFor(1000)));
            state.set(0, new BytesRef(new byte[5]));
            assertThat(breaker.getUsed(), equalTo(chargeFor(5) + chargeFor(1000)));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** Shrinking frees room, so a value that did not fit before the shrink can be set afterwards. */
    public void testShrinkingMakesRoomForOtherGroups() {
        long limit = 4 * 1024;
        CircuitBreaker breaker = newBreaker(ByteSizeValue.ofBytes(limit));
        try (BytesRefArrayState state = newState(breaker)) {
            state.set(0, new BytesRef(new byte[3000]));
            expectThrows(CircuitBreakingException.class, () -> state.set(1, new BytesRef(new byte[3000])));

            state.set(0, new BytesRef(new byte[10]));
            assertThat(breaker.getUsed(), lessThan(chargeFor(3000)));
            state.set(1, new BytesRef(new byte[3000]));
            assertThat(breaker.getUsed(), equalTo(chargeFor(10) + chargeFor(3000)));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** Closing returns everything to the breaker, however the values got to their final size. */
    public void testCloseReleasesTheBreakerAfterGrowingAndShrinking() {
        CircuitBreaker breaker = newBreaker(ByteSizeValue.ofMb(100));
        BytesRefArrayState state = newState(breaker);
        for (int round = 0; round < 5; round++) {
            for (int group = 0; group < 50; group++) {
                state.set(group, new BytesRef(new byte[randomIntBetween(0, 2000)]));
            }
        }
        assertThat(breaker.getUsed(), greaterThan(0L));
        state.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** Closing after a tripped breaker still returns everything. */
    public void testCloseAfterBreakerTripReleasesTheBreaker() {
        CircuitBreaker breaker = newBreaker(ByteSizeValue.ofBytes(2 * 1024));
        BytesRefArrayState state = newState(breaker);
        state.set(0, new BytesRef(new byte[100]));
        expectThrows(CircuitBreakingException.class, () -> state.set(0, new BytesRef(new byte[4096])));
        expectThrows(CircuitBreakingException.class, () -> state.set(1, new BytesRef(new byte[4096])));
        state.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** The blocks built from the state show the values as they were last overwritten. */
    public void testBlocksShowTheLatestValues() {
        CircuitBreaker breaker = newBreaker(ByteSizeValue.ofMb(100));
        Map<Integer, byte[]> model = new HashMap<>();
        int groups = randomIntBetween(1, 100);
        boolean withGaps = randomBoolean();
        DriverContext driverContext = new DriverContext(blockFactory().bigArrays(), blockFactory(), null);
        try (BytesRefArrayState state = newState(breaker)) {
            if (withGaps) {
                state.enableGroupIdTracking(new SeenGroupIds.Empty());
            }
            for (int round = 0; round < 4; round++) {
                for (int group = 0; group < groups; group++) {
                    if (withGaps == false || randomBoolean()) {
                        byte[] bytes = randomByteArrayOfLength(randomIntBetween(0, 40));
                        state.set(group, new BytesRef(bytes));
                        model.put(group, bytes);
                    }
                }
            }
            int[] selectedGroups = new int[groups];
            for (int i = 0; i < groups; i++) {
                selectedGroups[i] = i;
            }
            try (IntVector selected = blockFactory().newIntArrayVector(selectedGroups, groups)) {
                Block[] intermediate = new Block[2];
                Block values = state.toValuesBlock(selected, driverContext);
                try {
                    state.toIntermediate(intermediate, 0, selected, driverContext);
                    BytesRef scratch = new BytesRef();
                    BytesRefBlock valuesBlock = (BytesRefBlock) values;
                    BytesRefBlock intermediateValues = (BytesRefBlock) intermediate[0];
                    BooleanBlock intermediateSeen = (BooleanBlock) intermediate[1];
                    for (int group = 0; group < groups; group++) {
                        byte[] expected = model.get(group);
                        assertThat(intermediateSeen.getBoolean(intermediateSeen.getFirstValueIndex(group)), equalTo(expected != null));
                        if (expected == null) {
                            assertTrue("group " + group, valuesBlock.isNull(group));
                        } else {
                            BytesRef expectedRef = new BytesRef(expected);
                            assertThat(valuesBlock.getBytesRef(valuesBlock.getFirstValueIndex(group), scratch), equalTo(expectedRef));
                            assertThat(
                                intermediateValues.getBytesRef(intermediateValues.getFirstValueIndex(group), scratch),
                                equalTo(expectedRef)
                            );
                        }
                    }
                } finally {
                    Releasables.close(values, intermediate[0], intermediate[1]);
                }
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }
}
