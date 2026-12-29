/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.search.stats;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.test.ESTestCase;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

public class CoordinatorSearchLoadTests extends ESTestCase {

    private static final Index A = new Index("a", "a-uuid");
    private static final Index B = new Index("b", "b-uuid");

    private final AtomicLong clock = new AtomicLong(TimeUnit.HOURS.toNanos(1));
    private final CoordinatorSearchLoad load = new CoordinatorSearchLoad(
        new SearchStatsSettings(ClusterSettings.createBuiltInClusterSettings(Settings.EMPTY)),
        clock::get
    );

    public void testSplitAddsUpAndFollowsTheWeights() {
        int parts = between(1, 8);
        long[] weights = new long[parts];
        long totalWeight = 0;
        for (int i = 0; i < parts; i++) {
            weights[i] = between(1, 1000);
            totalWeight += weights[i];
        }
        long nanos = randomLongBetween(0, 1_000_000_000L);
        long cpuNanos = randomLongBetween(0, nanos);
        long[] nanosSums = new long[parts];
        long[] cpuSums = new long[parts];
        ShardSearchStats.split(parts, i -> weights[i], nanos, cpuNanos, (i, partNanos, partCpuNanos) -> {
            nanosSums[i] += partNanos;
            cpuSums[i] += partCpuNanos;
            assertThat(partCpuNanos <= partNanos, equalTo(true));
        });
        long nanosTotal = 0;
        long cpuTotal = 0;
        for (int i = 0; i < parts; i++) {
            nanosTotal += nanosSums[i];
            cpuTotal += cpuSums[i];
            assertThat((double) nanosSums[i], closeTo((double) nanos * weights[i] / totalWeight, 1.0));
        }
        assertThat(nanosTotal, equalTo(nanos));
        assertThat(cpuTotal, equalTo(cpuNanos));
    }

    public void testSplitIsEqualWhenNoPartHasWeight() {
        int parts = between(1, 8);
        long nanos = randomLongBetween(0, 1_000_000_000L);
        long cpuNanos = randomLongBetween(0, nanos);
        long[] nanosSums = new long[parts];
        long[] cpuSums = new long[parts];
        ShardSearchStats.split(parts, i -> 0, nanos, cpuNanos, (i, partNanos, partCpuNanos) -> {
            nanosSums[i] += partNanos;
            cpuSums[i] += partCpuNanos;
        });
        long nanosTotal = 0;
        long cpuTotal = 0;
        for (int i = 0; i < parts; i++) {
            nanosTotal += nanosSums[i];
            cpuTotal += cpuSums[i];
            assertThat((double) nanosSums[i], closeTo((double) nanos / parts, 1.0));
        }
        assertThat(nanosTotal, equalTo(nanos));
        assertThat(cpuTotal, equalTo(cpuNanos));
    }

    public void testRatesOfEachIndexFollowWhatItWasCharged() {
        long now = clock.get();
        load.charge(A, TimeUnit.SECONDS.toNanos(3), TimeUnit.SECONDS.toNanos(2), now);
        load.charge(B, TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(1), now);
        load.chargeWaiting(A, TimeUnit.MILLISECONDS.toNanos(500), now);

        Map<Index, SearchStats.Stats> stats = load.stats();
        assertThat(stats.keySet(), equalTo(Set.of(A, B)));
        SearchStats.Stats a = stats.get(A);
        SearchStats.Stats b = stats.get(B);
        assertThat(a.getCoordinatorLoadRate() / b.getCoordinatorLoadRate(), closeTo(3.0, 1e-9));
        assertThat(a.getCoordinatorCpuRate() / b.getCoordinatorCpuRate(), closeTo(2.0, 1e-9));
        assertThat(a.getCoordinatorCpuRate(), lessThan(a.getCoordinatorLoadRate()));
        assertThat(a.getCoordinatorWaitingRate(), greaterThan(0.0));
        assertThat(b.getCoordinatorWaitingRate(), equalTo(0.0));
        assertThat("only the coordinator rates", a.getSearchLoadRate(), equalTo(0.0));
        assertThat(load.totalChargedNanos(), equalTo(TimeUnit.SECONDS.toNanos(4)));
    }

    public void testWhatNoIndexTookIsKeptApart() {
        load.chargeUnattributed(TimeUnit.SECONDS.toNanos(2), TimeUnit.SECONDS.toNanos(1), clock.get());
        assertThat(load.stats().isEmpty(), equalTo(true));
        assertThat(load.unattributed().getCoordinatorLoadRate(), greaterThan(0.0));
        assertThat(load.unattributed().getCoordinatorCpuRate(), greaterThan(0.0));
        assertThat(load.totalChargedNanos(), equalTo(TimeUnit.SECONDS.toNanos(2)));
    }

    public void testRatesDecayWithTheHalfLife() {
        // long after the start, so that the time since the start does not weigh in
        clock.addAndGet(TimeUnit.DAYS.toNanos(30));
        load.charge(A, TimeUnit.SECONDS.toNanos(10), TimeUnit.SECONDS.toNanos(10), clock.get());
        double before = load.stats().get(A).getCoordinatorLoadRate();
        // the default half-life is 5 minutes
        clock.addAndGet(TimeUnit.MINUTES.toNanos(5));
        assertThat(load.stats().get(A).getCoordinatorLoadRate(), closeTo(before / 2, before * 1e-6));
    }

    public void testAnIndexFirstChargedLateDoesNotReadAsABurst() {
        clock.addAndGet(TimeUnit.HOURS.toNanos(1));
        load.charge(A, TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(1), clock.get());
        // a second of work in an hour is a small fraction of a thread
        assertThat(load.stats().get(A).getCoordinatorLoadRate(), lessThan(0.01));
    }

    public void testAnIndexWhoseRatesDecayedToNothingIsReportedUntilItIsPruned() {
        clock.addAndGet(TimeUnit.HOURS.toNanos(1));
        load.charge(A, TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(1), clock.get());
        clock.addAndGet(TimeUnit.DAYS.toNanos(30));
        load.charge(B, TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(1), clock.get());

        assertThat(load.stats().keySet(), equalTo(Set.of(A, B)));
        assertThat(load.stats().get(A).getCoordinatorLoadRate(), lessThan(CoordinatorSearchLoad.NEGLIGIBLE_RATE));
        load.prune(index -> false);
        assertThat(load.indices(), equalTo(1));
        assertThat(load.stats().keySet(), equalTo(Set.of(B)));
    }

    public void testRatesBelowTheNoiseStillAddUpToTheLoadOfTheNode() {
        clock.addAndGet(TimeUnit.DAYS.toNanos(30));
        // each index alone is under the noise, 10 of them are not
        int indices = randomIntBetween(10, 50);
        for (int i = 0; i < indices; i++) {
            long nanos = TimeUnit.MILLISECONDS.toNanos(10);
            load.charge(new Index("index-" + i, "uuid-" + i), nanos, nanos, clock.get());
        }
        Map<Index, SearchStats.Stats> stats = load.stats();
        assertThat(stats.size(), equalTo(indices));
        double each = stats.values().iterator().next().getCoordinatorLoadRate();
        assertThat(each, lessThan(CoordinatorSearchLoad.NEGLIGIBLE_RATE));
        double sum = 0;
        for (SearchStats.Stats indexStats : stats.values()) {
            assertThat(indexStats.getCoordinatorLoadRate(), closeTo(each, each * 1e-9));
            sum += indexStats.getCoordinatorLoadRate();
        }
        assertThat(sum, closeTo(indices * each, indices * each * 1e-9));
        assertThat(sum, greaterThan(CoordinatorSearchLoad.NEGLIGIBLE_RATE));
    }

    public void testAnIndexThatIsGoneIsPrunedWhateverItsRates() {
        clock.addAndGet(TimeUnit.HOURS.toNanos(1));
        load.charge(A, TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(1), clock.get());
        load.charge(B, TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(1), clock.get());
        load.prune(A::equals);
        assertThat(load.stats().keySet(), equalTo(Set.of(B)));
        assertThat(load.indices(), equalTo(1));
    }

    public void testAnIndexStillBeingChargedBuildsUpAcrossPrunes() {
        clock.addAndGet(TimeUnit.DAYS.toNanos(30));
        // each charge alone is far below the threshold, the pruning in between must not reset the entry
        int charges = randomIntBetween(50, 200);
        for (int i = 0; i < charges; i++) {
            clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
            if (randomBoolean()) {
                load.charge(A, TimeUnit.MILLISECONDS.toNanos(10), TimeUnit.MILLISECONDS.toNanos(10), clock.get());
            } else {
                load.chargeWaiting(A, TimeUnit.MILLISECONDS.toNanos(10), clock.get());
            }
            load.prune(index -> false);
            assertThat(load.indices(), equalTo(1));
        }
        assertThat(load.stats().get(A).getCoordinatorLoadRate(), greaterThan(CoordinatorSearchLoad.NEGLIGIBLE_RATE));
    }

    public void testAnIdleIndexIsKeptForAHalfLifeBeforeItIsPruned() {
        clock.addAndGet(TimeUnit.DAYS.toNanos(30));
        load.charge(A, TimeUnit.MILLISECONDS.toNanos(1), TimeUnit.MILLISECONDS.toNanos(1), clock.get());
        // the default half-life is 5 minutes
        clock.addAndGet(TimeUnit.MINUTES.toNanos(5) - 1);
        load.prune(index -> false);
        assertThat(load.indices(), equalTo(1));
        clock.addAndGet(1);
        load.prune(index -> false);
        assertThat(load.indices(), equalTo(0));
    }
}
