/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.scheduling;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.search.stats.CoordinatorSearchLoad;
import org.elasticsearch.index.search.stats.SearchStats;
import org.elasticsearch.index.search.stats.SearchStatsSettings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

public class CoordinatorQueryLoadTests extends ESTestCase {

    private static final Index A = new Index("a", "a-uuid");
    private static final Index B = new Index("b", "b-uuid");

    private final AtomicLong clock = new AtomicLong(TimeUnit.HOURS.toNanos(1));
    private final CoordinatorSearchLoad node = new CoordinatorSearchLoad(
        new SearchStatsSettings(ClusterSettings.createBuiltInClusterSettings(Settings.EMPTY)),
        clock::get
    );

    private static long seconds(long seconds) {
        return TimeUnit.SECONDS.toNanos(seconds);
    }

    private double ratio() {
        Map<Index, SearchStats.Stats> stats = node.stats();
        return stats.get(A).getCoordinatorLoadRate() / stats.get(B).getCoordinatorLoadRate();
    }

    public void testNothingIsChargedBeforeTheQueryCompletes() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.addShard(new ShardId(A, 0));
        load.charge(seconds(2), seconds(1), clock.get());
        load.chargeWaiting(seconds(1), clock.get());
        assertThat(node.stats().isEmpty(), equalTo(true));
        assertThat(node.totalChargedNanos(), equalTo(0L));

        load.complete(clock.get());
        assertThat(node.stats().get(A).getCoordinatorLoadRate(), greaterThan(0.0));
        assertThat(node.stats().get(A).getCoordinatorWaitingRate(), greaterThan(0.0));
        assertThat(node.totalChargedNanos(), equalTo(seconds(2)));
    }

    public void testSplitsByShares() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.addShard(new ShardId(A, 0));
        for (int i = 0; i < 3; i++) {
            load.addShard(new ShardId(B, i));
        }
        load.charge(seconds(4), seconds(4), clock.get());
        load.complete(clock.get());
        assertThat(ratio(), closeTo(1.0 / 3.0, 1e-9));
    }

    public void testSplitFollowsTheShardsKnownWhenTheQueryCompletes() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.addShard(new ShardId(A, 0));
        // charged before the query learned the shards of B, and split by the shards of the end
        load.charge(seconds(4), seconds(4), clock.get());
        for (int i = 0; i < 3; i++) {
            load.addShard(new ShardId(B, i));
        }
        load.complete(clock.get());
        assertThat(ratio(), closeTo(1.0 / 3.0, 1e-9));
    }

    /**
     * A merge is charged right away to the indices whose results it took in, by how many, and as the previous one did when it took
     * in none; until then by shards.
     */
    public void testMergesAreChargedToTheIndicesTheyTookIn() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        for (int i = 0; i < 3; i++) {
            load.addShard(new ShardId(A, i));
        }
        load.addShard(new ShardId(B, 0));
        var merge = load.mergeOf();

        // nothing consumed yet: by shards, three to one
        merge.charge(seconds(4), seconds(4), clock.get());
        assertThat(node.totalChargedNanos(), equalTo(seconds(4)));
        assertThat(ratio(), closeTo(3.0, 1e-9));

        // only B's results were taken in
        took(merge, B, 2);
        merge.charge(seconds(2), seconds(2), clock.get());
        // A has 3s and B has 1s + 2s
        assertThat(ratio(), closeTo(1.0, 1e-9));

        // nothing new: as the previous task, all to B
        merge.charge(seconds(3), seconds(3), clock.get());
        assertThat(ratio(), closeTo(3.0 / 6.0, 1e-9));

        // both grew, by three and one
        took(merge, A, 3);
        took(merge, B, 1);
        merge.charge(seconds(4), seconds(4), clock.get());
        // A has 3s + 3s, B has 6s + 1s
        assertThat(ratio(), closeTo(6.0 / 7.0, 1e-9));
        assertThat(node.totalChargedNanos(), equalTo(seconds(13)));
    }

    private static void took(CoordinatorQueryLoad.Merge merge, Index index, int results) {
        for (int i = 0; i < results; i++) {
            merge.took(new ShardId(index, 0));
        }
    }

    /**
     * The shards of other clusters weigh as much as the others, and their share is not charged to any index.
     */
    public void testShardsOfOtherClustersAreUnattributed() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.setShards(List.of(new ShardId(A, 0), new ShardId(B, 0)), 2);
        load.charge(seconds(4), seconds(4), clock.get());
        load.complete(clock.get());
        assertThat(ratio(), closeTo(1.0, 1e-9));
        assertThat(node.totalChargedNanos(), equalTo(seconds(4)));
        // each index has a quarter, and the other clusters have the other half
        double indexRate = node.stats().get(A).getCoordinatorLoadRate();
        assertThat(node.unattributed().getCoordinatorLoadRate() / indexRate, closeTo(2.0, 1e-9));
    }

    /**
     * A merge that took in results of other clusters only charges the work no index took.
     */
    public void testMergesOfResultsOfOtherClustersAreUnattributed() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.setShards(List.of(new ShardId(A, 0)), 1);
        var merge = load.mergeOf();
        merge.took(new ShardId(new Index("remote", "remote-uuid"), 0));
        merge.charge(seconds(2), seconds(2), clock.get());
        assertThat(node.stats().isEmpty(), equalTo(true));
        double unattributedRate = node.unattributed().getCoordinatorLoadRate();
        assertThat(unattributedRate, greaterThan(0.0));

        // then only a result of A
        took(merge, A, 1);
        merge.charge(seconds(2), seconds(2), clock.get());
        assertThat(node.stats().get(A).getCoordinatorLoadRate(), equalTo(unattributedRate));
        assertThat(node.unattributed().getCoordinatorLoadRate(), equalTo(unattributedRate));
    }

    public void testSetShardsReplacesTheShardsOfTheQuery() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        for (int i = 0; i < 3; i++) {
            load.addShard(new ShardId(A, i));
        }
        load.addShard(new ShardId(B, 0));
        load.setShards(List.of(new ShardId(B, 0), new ShardId(B, 1)), 0);
        load.charge(seconds(2), seconds(1), clock.get());
        load.complete(clock.get());
        assertThat(node.stats().keySet(), equalTo(Set.of(B)));
    }

    public void testWaitingOfAQueryThatReadsNoIndexIsUnattributed() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.chargeWaiting(seconds(1), clock.get());
        load.complete(clock.get());
        assertThat(node.stats().isEmpty(), equalTo(true));
        assertThat(node.unattributed().getCoordinatorWaitingRate(), greaterThan(0.0));
    }

    public void testWorkOfAQueryThatReadsNoIndexIsUnattributed() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.charge(seconds(2), seconds(1), clock.get());
        load.complete(clock.get());
        assertThat(node.stats().isEmpty(), equalTo(true));
        assertThat(node.unattributed().getCoordinatorLoadRate(), greaterThan(0.0));
        assertThat(node.totalChargedNanos(), equalTo(seconds(2)));
    }

    public void testAShardRetriedOnAnotherCopyCountsOnce() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.addShard(new ShardId(A, 0));
        load.addShard(new ShardId(A, 0));
        load.addShard(new ShardId(B, 0));
        load.charge(seconds(4), seconds(4), clock.get());
        load.complete(clock.get());
        assertThat(ratio(), closeTo(1.0, 1e-9));
    }

    public void testWaitingGoesToEachIndexInFull() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.addShard(new ShardId(A, 0));
        load.addShard(new ShardId(B, 0));
        load.chargeWaiting(seconds(1), clock.get());
        load.complete(clock.get());
        Map<Index, SearchStats.Stats> stats = node.stats();
        assertThat(stats.get(A).getCoordinatorWaitingRate(), greaterThan(0.0));
        assertThat(stats.get(A).getCoordinatorWaitingRate(), equalTo(stats.get(B).getCoordinatorWaitingRate()));
    }

    public void testWhatIsChargedAfterTheQueryCompletedIsSplitAsItComes() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.addShard(new ShardId(A, 0));
        load.complete(clock.get());
        assertThat(node.stats().isEmpty(), equalTo(true));

        load.charge(seconds(2), seconds(1), clock.get());
        assertThat(node.totalChargedNanos(), equalTo(seconds(2)));
        assertThat(node.stats().get(A).getCoordinatorLoadRate(), greaterThan(0.0));

        load.complete(clock.get());
        assertThat("completing again charges nothing twice", node.totalChargedNanos(), equalTo(seconds(2)));
    }

    /**
     * Whatever the order of the charges, the shards and the completion, what the tasks ran is charged once.
     */
    public void testEveryChargeIsChargedOnce() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        List<Index> indices = List.of(A, B, new Index("c", "c-uuid"));
        long charged = 0;
        boolean completed = false;
        for (int i = between(1, 50); i > 0; i--) {
            switch (between(0, 2)) {
                case 0 -> load.addShard(new ShardId(randomFrom(indices), between(0, 5)));
                case 1 -> {
                    long nanos = randomLongBetween(0, seconds(1));
                    load.charge(nanos, randomLongBetween(0, nanos), clock.get());
                    charged += nanos;
                }
                case 2 -> {
                    load.complete(clock.get());
                    completed = true;
                }
                default -> throw new AssertionError();
            }
            if (completed) {
                assertThat(node.totalChargedNanos(), equalTo(charged));
            }
        }
        load.complete(clock.get());
        assertThat(node.totalChargedNanos(), equalTo(charged));
    }

    /**
     * Charges racing the completion are charged once, wherever they land.
     */
    public void testChargesRacingTheCompletionAreNotLost() {
        CoordinatorQueryLoad load = new CoordinatorQueryLoad(node);
        load.addShard(new ShardId(A, 0));
        load.addShard(new ShardId(B, 0));
        int threads = between(2, 6);
        int chargesPerThread = between(100, 1000);
        long nanosPerCharge = 1_000;
        startInParallel(threads, thread -> {
            for (int i = 0; i < chargesPerThread; i++) {
                load.charge(nanosPerCharge, between(0, (int) nanosPerCharge), clock.get());
                if (thread == 0 && i == chargesPerThread / 2) {
                    load.complete(clock.get());
                }
            }
        });
        load.complete(clock.get());
        assertThat(node.totalChargedNanos(), equalTo(threads * chargesPerThread * nanosPerCharge));
    }
}
