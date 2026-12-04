/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.nullValue;

/** Tests for the arena layout of {@link BytesRefArrayState}: growth, in-place overwrite, empty and large values. */
public class BytesRefArrayStateArenaTests extends ESTestCase {

    /** Random sets against a model, with sizes that exercise in-place overwrite, relocation, and dedicated chunks. */
    public void testRandomSetsMatchModel() {
        var bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(200)).withCircuitBreaking();
        CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        long before = breaker.getUsed();
        Map<Integer, byte[]> model = new HashMap<>();
        try (BytesRefArrayState state = new BytesRefArrayState(bigArrays, breaker, "test")) {
            int maxGroup = randomIntBetween(1, 2000);
            for (int i = 0; i < 5000; i++) {
                int group = randomIntBetween(0, maxGroup);
                int len = switch (randomIntBetween(0, 20)) {
                    case 0 -> 0;
                    case 1 -> randomIntBetween(300_000, 600_000); // dedicated chunk
                    case 2, 3 -> randomIntBetween(100, 5000);
                    default -> randomIntBetween(1, 40);
                };
                byte[] bytes = randomByteArrayOfLength(len);
                // Embed in a larger array to check the offset is respected.
                byte[] padded = new byte[len + 6];
                System.arraycopy(bytes, 0, padded, 3, len);
                state.set(group, new BytesRef(padded, 3, len));
                model.put(group, bytes);
            }
            BytesRef scratch = new BytesRef();
            for (int g = 0; g <= maxGroup + 5; g++) {
                byte[] expected = model.get(g);
                assertThat(state.hasValue(g), equalTo(expected != null));
                if (expected == null) {
                    assertThat(state.getOrNull(g, scratch), nullValue());
                } else {
                    assertThat(state.getOrNull(g, scratch), equalTo(new BytesRef(expected)));
                    assertThat(state.get(g), equalTo(new BytesRef(expected)));
                }
            }
            assertThat(breaker.getUsed(), greaterThan(before));
        }
        assertThat(breaker.getUsed(), equalTo(before));
    }

    /**
     * A value that keeps growing relocates in the arena and leaves its old region behind. That space must stay a small
     * multiple of what the value needs, or a long run of slightly longer values would use far more than its size.
     */
    public void testAbandonedSpaceStaysBoundedWhenAValueKeepsGrowing() {
        var bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(200)).withCircuitBreaking();
        CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        int finalLength = 100_000;
        try (BytesRefArrayState state = new BytesRefArrayState(bigArrays, breaker, "test")) {
            for (int group = 0; group < 3; group++) {
                for (int len = 1; len <= finalLength; len++) {
                    state.set(group, new BytesRef(new byte[len]));
                }
            }
            // The values need 3 * finalLength bytes. Growing one byte at a time without slack would leave about
            // finalLength^2 / 2 bytes per group behind (5GB, far past the 200MB breaker). With slack the space left
            // behind is a small multiple of the live bytes; chunks the growing values skip add some more, so this
            // asserts a loose factor of ten rather than the exact bound.
            assertThat(breaker.getUsed(), lessThan(10L * 3 * finalLength + 64 * 1024));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testEmptyValue() {
        var bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(200)).withCircuitBreaking();
        CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        try (BytesRefArrayState state = new BytesRefArrayState(bigArrays, breaker, "test")) {
            state.set(3, new BytesRef());
            assertThat(state.hasValue(3), equalTo(true));
            assertThat(state.getOrNull(3).length, equalTo(0));
            state.set(3, new BytesRef("now longer"));
            assertThat(state.getOrNull(3), equalTo(new BytesRef("now longer")));
            state.set(3, new BytesRef());
            assertThat(state.getOrNull(3).length, equalTo(0));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testCloseIsIdempotent() {
        var bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(200)).withCircuitBreaking();
        CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        BytesRefArrayState state = new BytesRefArrayState(bigArrays, breaker, "test");
        state.set(10, new BytesRef("x"));
        state.close();
        state.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }
}
