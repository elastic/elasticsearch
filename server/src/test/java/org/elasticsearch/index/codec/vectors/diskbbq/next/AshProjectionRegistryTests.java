/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq.next;

import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.ash.AshProjectionMatrix;
import org.elasticsearch.index.codec.vectors.ash.SecondMomentAccumulator;
import org.elasticsearch.index.store.ShardCodecStateDirectory;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.OptionalMatchers.isEmpty;
import static org.elasticsearch.test.hamcrest.OptionalMatchers.isPresent;
import static org.elasticsearch.test.hamcrest.OptionalMatchers.isPresentWith;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Unit tests for the rules that decide a shard's shared projection matrix, see {@link AshProjectionRegistry}. Flushes and
 * merges using it are tested end to end, in {@link ESNextDiskASHVectorsFormatTests}.
 */
public class AshProjectionRegistryTests extends ESTestCase {

    private static final int DIMS = 8;
    private static final int N_DIMS = 4;
    private static final int FULL_SAMPLE = 100;

    /** The registry of a shard of its own, see {@link AshProjectionRegistry#of}. */
    private static AshProjectionRegistry registry() {
        return AshProjectionRegistry.of(ShardCodecStateDirectory.wrap(new ByteBuffersDirectory()));
    }

    private static AshProjectionMatrix learned(int nDims, int trainingSampleSize) {
        return AshProjectionMatrix.of(new float[DIMS * nDims], DIMS, nDims, UUID.randomUUID(), trainingSampleSize, 0.5f);
    }

    private static Optional<AshProjectionMatrix> shared(AshProjectionRegistry registry) {
        return registry.shared("f", DIMS, N_DIMS);
    }

    public void testNoSharedProjectionUntilOneIsOffered() {
        assertThat(shared(registry()), isEmpty());
    }

    public void testSharesOnlyProjectionLearnedFromFullSample() {
        AshProjectionRegistry registry = registry();
        registry.offer("f", learned(N_DIMS, FULL_SAMPLE - 1), FULL_SAMPLE);
        registry.offer("f", AshProjectionMatrix.seeded(DIMS, N_DIMS, randomLong(), null), FULL_SAMPLE);
        assertThat(shared(registry), isEmpty());

        AshProjectionMatrix full = learned(N_DIMS, randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE));
        registry.offer("f", full, FULL_SAMPLE);
        assertThat(shared(registry), isPresentWith(sameInstance(full)));
        assertThat("per field", registry.shared("g", DIMS, N_DIMS), isEmpty());
    }

    public void testKeepsTheFirstSharedProjection() {
        AshProjectionRegistry registry = registry();
        AshProjectionMatrix first = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("f", first, FULL_SAMPLE);
        registry.offer("f", learned(N_DIMS, FULL_SAMPLE), FULL_SAMPLE);
        assertThat(shared(registry), isPresentWith(sameInstance(first)));
    }

    public void testProjectionOfTheConfiguredShapeReplacesAnotherShape() {
        AshProjectionRegistry registry = registry();
        AshProjectionMatrix otherShape = learned(N_DIMS + 1, FULL_SAMPLE);
        registry.offer("f", otherShape, FULL_SAMPLE);
        assertThat("not of the shape asked for", shared(registry), isEmpty());
        assertThat(registry.shared("f", DIMS, N_DIMS + 1), isPresentWith(sameInstance(otherShape)));

        AshProjectionMatrix configured = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("f", configured, FULL_SAMPLE);
        assertThat(shared(registry), isPresentWith(sameInstance(configured)));
    }

    public void testReplaceSharedProjectionThatDoesNotFit() {
        AshProjectionRegistry registry = registry();
        AshProjectionMatrix stale = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("f", stale, FULL_SAMPLE);
        AshProjectionMatrix replacement = learned(N_DIMS, randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE));
        registry.replace("f", stale, replacement, FULL_SAMPLE);
        assertThat(shared(registry), isPresentWith(sameInstance(replacement)));
    }

    public void testReplacementWithoutFullSampleKeepsSharedProjection() {
        AshProjectionRegistry registry = registry();
        AshProjectionMatrix stale = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("f", stale, FULL_SAMPLE);
        registry.replace("f", stale, learned(N_DIMS, FULL_SAMPLE - 1), FULL_SAMPLE);
        assertThat(shared(registry), isPresentWith(sameInstance(stale)));

        // until a replacement learned from a full sample
        AshProjectionMatrix full = learned(N_DIMS, FULL_SAMPLE);
        registry.replace("f", stale, full, FULL_SAMPLE);
        assertThat(shared(registry), isPresentWith(sameInstance(full)));
    }

    public void testReplacingAnotherProjectionOffersTheReplacement() {
        AshProjectionRegistry registry = registry();
        // an input segment's matrix, not the shared one, did not fit: the merge's own matrix is offered
        AshProjectionMatrix replacement = learned(N_DIMS, FULL_SAMPLE);
        registry.replace("f", learned(N_DIMS, FULL_SAMPLE), replacement, FULL_SAMPLE);
        assertThat(shared(registry), isPresentWith(sameInstance(replacement)));

        // and does not replace the shared one, which is not the one that did not fit
        registry.replace("f", learned(N_DIMS, FULL_SAMPLE), learned(N_DIMS, FULL_SAMPLE), FULL_SAMPLE);
        registry.replace("f", learned(N_DIMS, FULL_SAMPLE), learned(N_DIMS, FULL_SAMPLE - 1), FULL_SAMPLE);
        assertThat(shared(registry), isPresentWith(sameInstance(replacement)));
    }

    /**
     * A field has one accumulator, once started, counted in the registry's memory, until a W learned from a full sample is
     * shared, offered or as a replacement, which discards it.
     */
    public void testAccumulatorUntilProjectionIsShared() {
        for (boolean replace : new boolean[] { false, true }) {
            AshProjectionRegistry registry = registry();
            long empty = registry.ramBytesUsed();
            assertThat(registry.startedAccumulator("f"), isEmpty());
            SecondMomentAccumulator accumulator = registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE)
                .orElseThrow();
            assertThat(
                registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE),
                isPresentWith(sameInstance(accumulator))
            );
            assertThat(registry.startedAccumulator("f"), isPresentWith(sameInstance(accumulator)));
            assertThat(registry.ramBytesUsed() - empty, greaterThanOrEqualTo(accumulator.ramBytesUsed()));

            registry.offer("f", learned(N_DIMS, FULL_SAMPLE - 1), FULL_SAMPLE);
            assertThat(
                "not shared",
                registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE),
                isPresentWith(sameInstance(accumulator))
            );

            AshProjectionMatrix full = learned(N_DIMS, FULL_SAMPLE);
            if (replace) {
                registry.replace("f", learned(N_DIMS, FULL_SAMPLE), full, FULL_SAMPLE);
            } else {
                registry.offer("f", full, FULL_SAMPLE);
            }
            assertThat(registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE), isEmpty());
            assertThat(registry.startedAccumulator("f"), isEmpty());
            assertThat(registry.ramBytesUsed(), equalTo(empty + RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY + full.ramBytesUsed()));
        }
    }

    /** Completes {@code pending} as the field's accumulator does, or as one no longer registered if it has none. */
    private static void complete(AshProjectionRegistry registry, AshProjectionRegistry.PendingSum pending) {
        SecondMomentAccumulator accumulator = registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE)
            .orElseGet(() -> new SecondMomentAccumulator("f", DIMS, FULL_SAMPLE, (a, sum) -> {}, NoopCircuitBreaker.INSTANCE));
        registry.completed("f", accumulator, pending);
    }

    private static AshProjectionRegistry.PendingSum pendingSum() {
        return pendingSum(NoopCircuitBreaker.INSTANCE);
    }

    /** A pending sum whose matrix is reserved on {@code breaker}, as an accumulator hands it off. */
    private static AshProjectionRegistry.PendingSum pendingSum(CircuitBreaker breaker) {
        float[] packedSecondMoment = new float[DIMS * (DIMS + 1) / 2];
        long bytes = RamUsageEstimator.sizeOf(packedSecondMoment);
        breaker.addEstimateBytesAndMaybeBreak(bytes, "test");
        Releasable reservation = Releasables.assertOnce(() -> breaker.addWithoutBreaking(-bytes));
        return new AshProjectionRegistry.PendingSum(
            new SecondMomentAccumulator.Completed(packedSecondMoment, FULL_SAMPLE, reservation),
            DIMS,
            N_DIMS
        );
    }

    /**
     * A pending sum keeps its reservation until a merge that took it closes it, or sharing a W drops it, whether it was
     * pending first or completed after.
     */
    public void testPendingSumIsReleasedOnceDropped() {
        CircuitBreaker breaker = VectorTestUtils.segmentBuildBreaker(1024L * 1024 * 1024);
        AshProjectionRegistry registry = registry();
        AshProjectionRegistry.PendingSum pending = pendingSum(breaker);
        long bytes = breaker.getUsed();
        complete(registry, pending);
        assertThat(breaker.getUsed(), equalTo(bytes));
        if (randomBoolean()) {
            AshProjectionRegistry.PendingSum taken = registry.takePendingSum("f", DIMS, N_DIMS).orElseThrow();
            assertThat("held by the merge learning from it", breaker.getUsed(), equalTo(bytes));
            taken.sum().close();
            registry.abandonPendingSum("f");
        } else {
            registry.offer("f", learned(N_DIMS, FULL_SAMPLE), FULL_SAMPLE);
        }
        assertThat(breaker.getUsed(), equalTo(0L));
        registry.offer("f", learned(N_DIMS, FULL_SAMPLE), FULL_SAMPLE);
        complete(registry, pendingSum(breaker));
        assertThat("completed after a W is shared", breaker.getUsed(), equalTo(0L));
    }

    /** Flushes asking for an accumulator while its sum completes get it or none, never a second one with its own sum. */
    public void testNoSecondAccumulatorWhileASumCompletes() {
        CircuitBreaker breaker = VectorTestUtils.segmentBuildBreaker(1024L * 1024 * 1024);
        AshProjectionRegistry registry = registry();
        for (int round = 0; round < 20; round++) {
            SecondMomentAccumulator first = registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, breaker).orElseThrow();
            AtomicInteger others = new AtomicInteger();
            runInParallel(randomIntBetween(2, 4), i -> {
                if (i == 0) {
                    registry.completed("f", first, pendingSum(breaker));
                } else {
                    for (int j = 0; j < 100; j++) {
                        registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, breaker)
                            .filter(accumulator -> accumulator != first)
                            .ifPresent(accumulator -> others.incrementAndGet());
                    }
                }
            });
            assertThat("second accumulators started", others.get(), equalTo(0));
            registry.takePendingSum("f", DIMS, N_DIMS).orElseThrow().sum().close();
            registry.abandonPendingSum("f");
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    /** A registry that isn't a shard's, its directory unwrapped, starts no accumulator. */
    public void testUnsharedRegistryStartsNoAccumulator() {
        AshProjectionRegistry registry = AshProjectionRegistry.of(new ByteBuffersDirectory());
        assertThat(registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE), isEmpty());
    }

    /**
     * A pending sum, counted in memory, replaces the field's accumulator, and is taken once, by one of concurrent takers; no
     * accumulator starts until the taker shares a W or abandons the sum.
     */
    public void testPendingSumIsTakenOnce() {
        AshProjectionRegistry registry = registry();
        long empty = registry.ramBytesUsed();
        registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE).orElseThrow();
        AshProjectionRegistry.PendingSum pending = pendingSum();
        complete(registry, pending);
        assertThat(
            registry.ramBytesUsed(),
            equalTo(empty + RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY + RamUsageEstimator.sizeOf(pending.sum().packedSecondMoment()))
        );
        assertThat(
            "none while a sum is pending",
            registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE),
            isEmpty()
        );
        assertThat("of another shape", registry.takePendingSum("f", DIMS, N_DIMS + 1), isEmpty());

        List<AshProjectionRegistry.PendingSum> taken = new CopyOnWriteArrayList<>();
        startInParallel(randomIntBetween(2, 4), i -> registry.takePendingSum("f", DIMS, N_DIMS).ifPresent(taken::add));
        assertThat(taken, contains(sameInstance(pending)));
        assertThat(registry.takePendingSum("f", DIMS, N_DIMS), isEmpty());
        assertThat("while W is learned", registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE), isEmpty());
        assertThat("the marker's entry", registry.ramBytesUsed(), equalTo(empty + RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY));

        if (randomBoolean()) {
            AshProjectionMatrix full = learned(N_DIMS, FULL_SAMPLE);
            registry.offer("f", full, FULL_SAMPLE);
            assertThat(shared(registry), isPresentWith(sameInstance(full)));
            assertThat(registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE), isEmpty());
            assertThat(registry.startedAccumulator("f"), isEmpty());
            assertThat(registry.ramBytesUsed(), equalTo(empty + RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY + full.ramBytesUsed()));
        } else {
            registry.abandonPendingSum("f");
            assertThat(registry.ramBytesUsed(), equalTo(empty));
            assertThat(registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, NoopCircuitBreaker.INSTANCE), isPresent());
        }
        assertThat(registry.takePendingSum("f", DIMS, N_DIMS), isEmpty());
    }

    /** A merge learning W from the taken sum gets the W shared meanwhile by a full-sample flush, not its own. */
    public void testOfferReturnsProjectionSharedWhileLearning() {
        AshProjectionRegistry registry = registry();
        complete(registry, pendingSum());
        registry.takePendingSum("f", DIMS, N_DIMS).orElseThrow();
        AshProjectionMatrix flushed = learned(N_DIMS, FULL_SAMPLE);
        assertThat(registry.offer("f", flushed, FULL_SAMPLE), sameInstance(flushed));
        assertThat(registry.offer("f", learned(N_DIMS, FULL_SAMPLE), FULL_SAMPLE), sameInstance(flushed));
        AshProjectionMatrix unshared = learned(N_DIMS + 1, FULL_SAMPLE - 1);
        assertThat("none of its shape", registry.offer("f", unshared, FULL_SAMPLE), sameInstance(unshared));
        assertThat(shared(registry), isPresentWith(sameInstance(flushed)));
    }

    /** Sharing a W, offered or as a replacement, drops the pending sum; a sum completed after that is dropped too. */
    public void testSharedProjectionDropsPendingSum() {
        AshProjectionRegistry registry = registry();
        long empty = registry.ramBytesUsed();
        complete(registry, pendingSum());
        AshProjectionMatrix full = learned(N_DIMS, FULL_SAMPLE);
        if (randomBoolean()) {
            registry.replace("f", learned(N_DIMS, FULL_SAMPLE), full, FULL_SAMPLE);
        } else {
            registry.offer("f", full, FULL_SAMPLE);
        }
        assertThat(registry.takePendingSum("f", DIMS, N_DIMS), isEmpty());
        complete(registry, pendingSum());
        assertThat(registry.takePendingSum("f", DIMS, N_DIMS), isEmpty());
        assertThat(registry.ramBytesUsed(), equalTo(empty + RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY + full.ramBytesUsed()));
    }

    public void testRamBytesUsedCountsSharedProjection() {
        AshProjectionRegistry registry = registry();
        long empty = registry.ramBytesUsed();
        AshProjectionMatrix matrix = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("f", matrix, FULL_SAMPLE);
        long withMatrix = registry.ramBytesUsed();
        assertThat(withMatrix - empty, greaterThanOrEqualTo(matrix.ramBytesUsed()));
    }

    /**
     * Releasing the transient state drops accumulators and pending sums, releasing their reservations, and keeps the shared
     * W; a sum a merge took stays reserved until the merge closes it, and fields without a W start new accumulators.
     */
    public void testReleasingTransientStateKeepsOnlySharedProjections() {
        CircuitBreaker breaker = VectorTestUtils.segmentBuildBreaker(1024L * 1024 * 1024);
        AshProjectionRegistry registry = registry();
        complete(registry, pendingSum(breaker));
        boolean taken = randomBoolean();
        Optional<AshProjectionRegistry.PendingSum> learning = taken ? registry.takePendingSum("f", DIMS, N_DIMS) : Optional.empty();
        SecondMomentAccumulator accumulator = registry.accumulator("g", DIMS, N_DIMS, FULL_SAMPLE, breaker).orElseThrow();
        AshProjectionMatrix shared = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("h", shared, FULL_SAMPLE);

        registry.releaseTransientState();
        assertThat(registry.shared("h", DIMS, N_DIMS), isPresentWith(sameInstance(shared)));
        assertThat(registry.startedAccumulator("g"), isEmpty());
        assertThat(registry.accumulator("g", DIMS, N_DIMS, FULL_SAMPLE, breaker), isPresentWith(not(sameInstance(accumulator))));
        assertThat(registry.takePendingSum("f", DIMS, N_DIMS), isEmpty());
        if (taken) {
            assertThat("held by the merge", breaker.getUsed(), greaterThan(0L));
            learning.orElseThrow().sum().close();
            registry.abandonPendingSum("f");
        }
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(registry.accumulator("f", DIMS, N_DIMS, FULL_SAMPLE, breaker), isPresent());
    }
}
