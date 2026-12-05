/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class CiPartPlannerTests {

    @Test
    public void testPlacesEveryProjectWithTestsOrOtherWork() {
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":a:test", 60.0, ":b:test", 60.0, ":test", 10.0),
            Map.of(":c", 5.0, ":a", 1.0)
        );

        CiPartAssignment assignment = CiPartPlanner.plan(new CiPartPlanner.Config(3, 4, false), durations);

        assertThat(assignment.projects().keySet(), equalTo(Set.of(":", ":a", ":b", ":c")));
    }

    @Test
    public void testKeepsTheLongestProjectsApart() {
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":a:test", 600.0, ":a:internalClusterTest", 300.0, ":b:test", 800.0, ":c:test", 80.0, ":d:test", 90.0),
            Map.of()
        );

        CiPartAssignment assignment = CiPartPlanner.plan(new CiPartPlanner.Config(2, 1, false), durations);

        // longest first: :a (900) and :b (800) take a part each, then :d and :c fill the shorter one
        assertThat(assignment.homePart(":a"), not(equalTo(assignment.homePart(":b"))));
        assertThat(assignment.homePart(":c"), equalTo(assignment.homePart(":b")));
        assertThat(assignment.homePart(":d"), equalTo(assignment.homePart(":b")));
    }

    @Test
    public void testAProjectRunsItsTasksOneAfterAnotherUnlessTheyRunInParallel() {
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":a:test", 600.0, ":a:internalClusterTest", 600.0, ":b:test", 60.0),
            Map.of(":a", 60.0)
        );
        CiPartAssignment assignment = new CiPartAssignment(1, Map.of(":a", 1, ":b", 1));

        // one at a time, :a takes all of its 1260s even with many workers
        assertThat(CiPartPlanner.estimatedMinutes(assignment, new CiPartPlanner.Config(1, 100, false), durations)[0], closeTo(21.0, 1e-9));
        // in parallel, its longest test task is what cannot be shortened
        assertThat(CiPartPlanner.estimatedMinutes(assignment, new CiPartPlanner.Config(1, 100, true), durations)[0], closeTo(10.0, 1e-9));
        // with few workers, the total work divided by the workers dominates
        assertThat(CiPartPlanner.estimatedMinutes(assignment, new CiPartPlanner.Config(1, 1, true), durations)[0], closeTo(22.0, 1e-9));
    }

    @Test
    public void testIsDeterministic() {
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":a:test", 100.0, ":b:test", 100.0, ":c:test", 100.0, ":d:test", 100.0),
            Map.of()
        );
        CiPartPlanner.Config config = new CiPartPlanner.Config(2, 1, true);

        assertThat(CiPartPlanner.plan(config, durations), equalTo(CiPartPlanner.plan(config, durations)));
        // ties go to the lower part, so equal projects alternate
        assertThat(CiPartPlanner.plan(config, durations).projects(), equalTo(Map.of(":a", 1, ":b", 2, ":c", 1, ":d", 2)));
    }

    @Test
    public void testParsesInputsAndIgnoresUnknownFields() {
        CiPartPlanner.Config config = CiPartPlanner.parseConfig("""
            { "parts": 3, "workers": 8, "parallelProjectTasks": true, "somethingNew": 1 }
            """);
        CiPartPlanner.Durations durations = CiPartPlanner.parseDurations("""
            { "source": "x", "tests": { ":a:test": 12.5 }, "items": { ":a:test": { "by": "class", "seconds": {} } } }
            """);

        assertThat(config, equalTo(new CiPartPlanner.Config(3, 8, true)));
        assertThat(durations.tests(), equalTo(Map.of(":a:test", 12.5)));
        assertThat(durations.projects(), equalTo(Map.of()));
    }

    @Test
    public void testTheLeaseModelBalancesLeaseTimeNotWallTime() {
        // every task takes 600 s, but :a runs many forks and holds 4800 s of leases
        CiPartPlanner.Durations durations = leaseDurations(
            Map.of(":a:javaRestTest", 600.0, ":b:test", 600.0, ":c:test", 600.0, ":d:test", 600.0),
            Map.of(":a:javaRestTest", 4800.0, ":b:test", 600.0, ":c:test", 600.0, ":d:test", 600.0),
            Map.of()
        );

        // by task time all four are equal, so they alternate
        CiPartAssignment byTasks = CiPartPlanner.plan(new CiPartPlanner.Config(2, 4, true), durations);
        assertThat(byTasks.homePart(":c"), equalTo(byTasks.homePart(":a")));
        // by lease time :a alone fills a part
        CiPartAssignment byLeases = CiPartPlanner.plan(leaseConfig(2, 4, List.of(), 0), durations);
        assertThat(byLeases.homePart(":b"), not(equalTo(byLeases.homePart(":a"))));
        assertThat(byLeases.homePart(":c"), equalTo(byLeases.homePart(":b")));
        assertThat(byLeases.homePart(":d"), equalTo(byLeases.homePart(":b")));
        assertThat(byLeases.forks(), equalTo(Map.of()));
    }

    @Test
    public void testATaskWithoutLeaseTimeCountsItsDuration() {
        CiPartPlanner.Durations durations = leaseDurations(Map.of(":a:test", 600.0, ":b:test", 600.0), Map.of(":a:test", 1200.0), Map.of());
        CiPartAssignment assignment = new CiPartAssignment(1, Map.of(":a", 1, ":b", 1));

        // (1200 + 600) / 2 leases
        assertThat(CiPartPlanner.estimatedMinutes(assignment, leaseConfig(1, 2, List.of(), 0), durations)[0], closeTo(15.0, 1e-9));
    }

    @Test
    public void testTheTaskTimeModelIgnoresLeaseTimes() {
        Map<String, Double> tests = Map.of(":a:javaRestTest", 600.0, ":b:test", 600.0, ":c:test", 300.0);
        CiPartPlanner.Durations withLeases = leaseDurations(tests, Map.of(":a:javaRestTest", 4800.0), Map.of(":a:javaRestTest", 9));
        CiPartPlanner.Config config = new CiPartPlanner.Config(2, 4, true);

        assertThat(CiPartPlanner.plan(config, withLeases), equalTo(CiPartPlanner.plan(config, new CiPartPlanner.Durations(tests, Map.of()))));
    }

    @Test
    public void testForksFollowLeaseTimeUpToTheBudgetAndTheClasses() {
        CiPartPlanner.Durations durations = leaseDurations(
            Map.of(":a:javaRestTest", 900.0, ":b:yamlRestTest", 900.0, ":c:javaRestTest", 100.0, ":d:test", 900.0, ":e:javaRestTest", 300.0),
            Map.of(":a:javaRestTest", 3000.0, ":b:yamlRestTest", 1000.0, ":c:javaRestTest", 100.0, ":d:test", 3000.0),
            Map.of(":b:yamlRestTest", 1)
        );

        CiPartAssignment assignment = CiPartPlanner.plan(leaseConfig(2, 12, List.of(8, 2, 1, 1), 600), durations);

        assertThat(
            assignment.forks(),
            equalTo(
                Map.of(
                    // 3000 / 600 = 5, capped at the budget's 4 layers
                    ":a:javaRestTest",
                    4,
                    // 2 by lease time, but one class runs in one fork
                    ":b:yamlRestTest",
                    1,
                    ":c:javaRestTest",
                    1,
                    // no lease time measured: its duration, 300 s
                    ":e:javaRestTest",
                    1
                )
            )
        );
        assertThat(assignment.forkBudget(), equalTo(List.of(8, 2, 1, 1)));
    }

    @Test
    public void testASizedTaskTakesItsLeaseTimeOverItsForks() {
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":a:javaRestTest", 600.0),
            Map.of(),
            Map.of(":a:javaRestTest", 60.0),
            Map.of(),
            Map.of(":a:javaRestTest", 2400.0),
            Map.of()
        );
        CiPartPlanner.Config config = leaseConfig(1, 12, List.of(8, 2, 1, 1), 600);

        CiPartAssignment assignment = CiPartPlanner.plan(config, durations);

        assertThat(assignment.forksOf(":a:javaRestTest"), equalTo(4));
        // 2400 s over 4 forks plus its 60 s fixed cost; the 12 leases would take only 200 s
        assertThat(CiPartPlanner.estimatedMinutes(assignment, config, durations)[0], closeTo(11.0, 1e-9));
    }

    @Test
    public void testTasksOnALayerWithRoomForOneTakeTurns() {
        // :a and :b get 2 forks each, and layer 2 runs one task at a time: together they would take 1200 s
        CiPartPlanner.Durations durations = leaseDurations(
            Map.of(":a:javaRestTest", 600.0, ":b:javaRestTest", 600.0, ":c:test", 600.0),
            Map.of(":a:javaRestTest", 1200.0, ":b:javaRestTest", 1200.0, ":c:test", 7200.0),
            Map.of()
        );

        CiPartAssignment assignment = CiPartPlanner.plan(leaseConfig(2, 12, List.of(4, 1), 600), durations);

        assertThat(assignment.forks(), equalTo(Map.of(":a:javaRestTest", 2, ":b:javaRestTest", 2)));
        assertThat(assignment.homePart(":b"), not(equalTo(assignment.homePart(":a"))));
        CiPartAssignment together = new CiPartAssignment(
            1,
            Map.of(":a", 1, ":b", 1, ":c", 1),
            Map.of(),
            Map.of(),
            Map.of(),
            assignment.forks(),
            List.of(4, 1)
        );
        assertThat(CiPartPlanner.estimatedMinutes(together, leaseConfig(1, 12, List.of(4, 1), 600), durations)[0], closeTo(20.0, 1e-9));
    }

    @Test
    public void testATaskThatRanSeriallyGetsOneFork() {
        // its duration is most of its lease time: its build runs one fork, so more would only be reserved
        CiPartPlanner.Durations durations = leaseDurations(
            Map.of(":a:javaRestTest", 1150.0, ":b:javaRestTest", 700.0),
            Map.of(":a:javaRestTest", 1200.0, ":b:javaRestTest", 1200.0),
            Map.of()
        );

        CiPartAssignment assignment = CiPartPlanner.plan(leaseConfig(1, 12, List.of(4, 1), 600), durations);

        assertThat(assignment.forks(), equalTo(Map.of(":a:javaRestTest", 1, ":b:javaRestTest", 2)));
    }

    @Test
    public void testATaskWithOneForkTakesAtLeastItsMeasuredDuration() {
        // it ran serially in 1344 s: its 1189 s of class time plus a 43 s fixed cost would understate it
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":a:javaRestTest", 1344.0),
            Map.of(),
            Map.of(":a:javaRestTest", 43.0),
            Map.of(),
            Map.of(":a:javaRestTest", 1189.0),
            Map.of()
        );
        CiPartPlanner.Config config = leaseConfig(1, 12, List.of(4, 1), 600);

        CiPartAssignment assignment = CiPartPlanner.plan(config, durations);

        assertThat(assignment.forksOf(":a:javaRestTest"), equalTo(1));
        assertThat(CiPartPlanner.estimatedMinutes(assignment, config, durations)[0], closeTo(22.4, 1e-9));
    }

    @Test
    public void testEstimatesAnAssignmentWithMoreForksThanTheConfigsBudget() {
        // a checked-in assignment planned with a longer budget than the config now has
        CiPartPlanner.Durations durations = leaseDurations(Map.of(":a:javaRestTest", 600.0), Map.of(":a:javaRestTest", 1800.0), Map.of());
        CiPartAssignment assignment = new CiPartAssignment(
            1,
            Map.of(":a", 1),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(":a:javaRestTest", 3),
            List.of(4, 1, 1)
        );

        double[] minutes = CiPartPlanner.estimatedMinutes(assignment, leaseConfig(1, 12, List.of(4, 1), 600), durations);

        // 1800 s over 3 forks; the third layer is not in the config's budget, so it bounds nothing
        assertThat(minutes[0], closeTo(10.0, 1e-9));
    }

    @Test
    public void testParsesTheLeaseModel() {
        CiPartPlanner.Config config = CiPartPlanner.parseConfig("""
            { "parts": 3, "workers": 8, "parallelProjectTasks": true, "leases": 12, "forkBudget": [8, 2, 1, 1], "forkTargetSeconds": 600 }
            """);
        CiPartPlanner.Durations durations = CiPartPlanner.parseDurations("""
            { "source": "x", "tests": { ":a:test": 12.5 }, "leases": { ":a:test": 50 }, "classes": { ":a:test": 4 } }
            """);

        assertThat(config, equalTo(leaseConfig(3, 12, List.of(8, 2, 1, 1), 600)));
        assertThat(durations.leases(), equalTo(Map.of(":a:test", 50.0)));
        assertThat(durations.classes(), equalTo(Map.of(":a:test", 4)));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsAForkBudgetWithoutLeases() {
        leaseConfig(2, 0, List.of(8, 2), 600);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsAForkBudgetWithoutATarget() {
        leaseConfig(2, 12, List.of(8, 2), 0);
    }

    private static CiPartPlanner.Config leaseConfig(int parts, int leases, List<Integer> forkBudget, int forkTargetSeconds) {
        return new CiPartPlanner.Config(
            parts,
            8,
            true,
            0,
            Map.of(),
            0,
            0,
            0,
            List.of(),
            Map.of(),
            leases,
            forkBudget,
            forkTargetSeconds
        );
    }

    private static CiPartPlanner.Durations leaseDurations(
        Map<String, Double> tests,
        Map<String, Double> leases,
        Map<String, Integer> classes
    ) {
        return new CiPartPlanner.Durations(tests, Map.of(), Map.of(), Map.of(), leases, classes);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsNonPositiveWorkers() {
        new CiPartPlanner.Config(2, 0, false);
    }

    @Test
    public void testItemDurationsOverrideEvenShares() {
        CiPartPlanner.Config config = pinned(2, 1, Map.of(":x:javaRestTest", new CiPartAssignment.Split(2, CiPartAssignment.SplitBy.CLASS)), 0);
        // shard 0 holds one long class; an even split would put :y (300s) next to it
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":x:javaRestTest", 1000.0, ":y:test", 300.0),
            Map.of(),
            Map.of(),
            Map.of(":x:javaRestTest", classes(2, 800.0, 200.0))
        );
        CiPartAssignment assignment = CiPartPlanner.plan(config, durations);
        assertThat(assignment.homePart(":y"), equalTo(assignment.partOfShard(":x:javaRestTest", 1)));
    }

    @Test
    public void testEveryShardPaysTheTaskOverhead() {
        // 600 s of work plus 60 s of fixed cost per execution: two shards are 360 s each, not 330
        CiPartPlanner.Config config = pinned(2, 8, Map.of(":x:javaRestTest", new CiPartAssignment.Split(2, CiPartAssignment.SplitBy.CLASS)), 60);
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(Map.of(":x:javaRestTest", 660.0), Map.of());
        CiPartAssignment assignment = CiPartPlanner.plan(config, durations);
        for (double minutes : CiPartPlanner.estimatedMinutes(assignment, config, durations)) {
            assertThat(minutes, equalTo(6.0));
        }
        // a measured overhead for the task wins over the default, and item durations are work only
        CiPartPlanner.Durations measured = new CiPartPlanner.Durations(
            Map.of(":x:javaRestTest", 660.0),
            Map.of(),
            Map.of(":x:javaRestTest", 120.0),
            Map.of(":x:javaRestTest", classes(2, 420.0, 120.0))
        );
        double[] minutes = CiPartPlanner.estimatedMinutes(CiPartPlanner.plan(config, measured), config, measured);
        Arrays.sort(minutes);
        assertThat(minutes[0], equalTo(4.0));
        assertThat(minutes[1], equalTo(9.0));
    }

    @Test
    public void testShardsOfOneTaskGoToDifferentPartsWhileThereAreParts() {
        // the short shards would fit next to each other behind the long project's part, but they are split to run in parallel
        CiPartPlanner.Config config = pinned(3, 8, Map.of(":heap:test", new CiPartAssignment.Split(4, CiPartAssignment.SplitBy.CLASS)), 0);
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(Map.of(":big:test", 1000.0, ":heap:test", 800.0), Map.of());
        CiPartAssignment assignment = CiPartPlanner.plan(config, durations);
        Set<Integer> parts = new HashSet<>();
        for (int shard = 0; shard < 3; shard++) {
            parts.add(assignment.partOfShard(":heap:test", shard));
        }
        // the first three shards take a part each; the fourth has to share
        assertThat(parts.size(), equalTo(3));
    }

    @Test
    public void testAProjectWhoseTestsAreAllSplitStillHasAHomePart() {
        CiPartPlanner.Config config = pinned(2, 8, Map.of(":x:test", new CiPartAssignment.Split(2, CiPartAssignment.SplitBy.CLASS)), 0);
        CiPartAssignment assignment = CiPartPlanner.plan(config, new CiPartPlanner.Durations(Map.of(":x:test", 100.0), Map.of()));
        assertThat(assignment.places(":x"), equalTo(true));
    }

    @Test
    public void testWithoutParallelProjectTasksAShardInItsHomePartRunsAfterTheProjectsOtherWork() {
        CiPartPlanner.Config serial = new CiPartPlanner.Config(
            1,
            100,
            false,
            0,
            Map.of(":x:javaRestTest", new CiPartAssignment.Split(2, CiPartAssignment.SplitBy.CLASS)),
            0,
            0,
            0,
            List.of()
        );
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(Map.of(":x:javaRestTest", 600.0, ":x:test", 300.0), Map.of());
        CiPartAssignment assignment = CiPartPlanner.plan(serial, durations);
        // one part holds everything: 300 s of :x:test, then both 300 s shards, one at a time
        assertThat(CiPartPlanner.estimatedMinutes(assignment, serial, durations)[0], equalTo(15.0));
    }

    @Test
    public void testHeavyTestLimitSpreadsClusterTestsAcrossParts() {
        // with enough workers, four 600 s cluster test projects would finish as fast on one part as on two; with a limit of
        // two cluster tests at a time per part, one part would take 20 minutes, so the planner spreads them two and two
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":a:javaRestTest", 600.0, ":b:javaRestTest", 600.0, ":c:javaRestTest", 600.0, ":d:javaRestTest", 600.0),
            Map.of()
        );
        CiPartPlanner.Config limited = new CiPartPlanner.Config(2, 16, true, 2, Map.of(), 0, 0, 0, List.of());
        CiPartAssignment assignment = CiPartPlanner.plan(limited, durations);
        for (double minutes : CiPartPlanner.estimatedMinutes(assignment, limited, durations)) {
            assertThat(minutes, equalTo(10.0));
        }
        // unit tests are not limited
        CiPartPlanner.Durations unitTests = new CiPartPlanner.Durations(Map.of(":a:test", 600.0, ":b:test", 600.0, ":c:test", 600.0), Map.of());
        CiPartAssignment single = new CiPartAssignment(1, Map.of(":a", 1, ":b", 1, ":c", 1));
        assertThat(CiPartPlanner.estimatedMinutes(single, new CiPartPlanner.Config(1, 16, true, 2, Map.of(), 0, 0, 0, List.of()), unitTests)[0], equalTo(10.0));
    }

    @Test
    public void testSplitsATaskIntoTheFewestShardsThatFitTheTarget() {
        // 1200 s of work in four 300 s classes plus 60 s of fixed cost: two shards of 600 + 60 fit a 700 s target
        CiPartPlanner.Config config = config(700, 8, List.of());
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":x:javaRestTest", 1260.0, ":y:test", 100.0),
            Map.of(),
            Map.of(":x:javaRestTest", 60.0),
            Map.of(":x:javaRestTest", classes(2, 300.0, 300.0, 300.0, 300.0))
        );
        CiPartAssignment assignment = CiPartPlanner.plan(config, durations);
        assertThat(assignment.split(":x:javaRestTest"), equalTo(new CiPartAssignment.Split(2, CiPartAssignment.SplitBy.CLASS)));
        assertThat(assignment.split(":y:test"), nullValue());
        assertThat(assignment.partOfShard(":x:javaRestTest", 0), not(equalTo(assignment.partOfShard(":x:javaRestTest", 1))));
    }

    @Test
    public void testDoesNotSplitATaskThatFitsTheTarget() {
        CiPartPlanner.Config config = config(700, 8, List.of());
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":x:javaRestTest", 650.0),
            Map.of(),
            Map.of(),
            Map.of(":x:javaRestTest", classes(2, 300.0, 300.0))
        );
        assertThat(CiPartPlanner.splits(config, durations), equalTo(Map.of()));
    }

    @Test
    public void testOneLongItemBoundsTheSplit() {
        // one 900 s class cannot be spread: more shards never get below it, so the fewest shards with the shortest longest
        // shard win (2: 900 + 0 and the rest), not the maximum
        CiPartPlanner.Config config = config(600, 8, List.of());
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":x:javaRestTest", 1200.0),
            Map.of(),
            Map.of(":x:javaRestTest", 0.0),
            Map.of(":x:javaRestTest", classes(2, 900.0, 300.0))
        );
        assertThat(CiPartPlanner.splits(config, durations).get(":x:javaRestTest").count(), equalTo(2));
        assertThat(CiPartPlanner.shardWork(classes(2, 900.0, 300.0), 1200.0, 2), equalTo(new double[] { 900.0, 300.0 }));
    }

    @Test
    public void testNeverSplitsIntoShardsWithoutItems() {
        // one long class and three short ones: where the long class is alone, more shards look no worse, but a shard
        // without any class would start its clusters to run nothing
        Map<String, Double> seconds = Map.of(
            "org.elasticsearch.backwards.HotThreadsIT",
            83.5,
            "org.elasticsearch.backwards.IndexingIT",
            21.7,
            "org.elasticsearch.backwards.MixedClusterClientYamlTestSuiteIT",
            986.9,
            "org.elasticsearch.backwards.RareTermsIT",
            8.0
        );
        CiPartPlanner.Items items = new CiPartPlanner.Items(CiPartAssignment.SplitBy.CLASS, seconds);
        String task = ":qa:mixed-cluster:javaRestTest";
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(task, 1111.0),
            Map.of(),
            Map.of(task, 17.0),
            Map.of(task, items)
        );
        CiPartAssignment.Split split = CiPartPlanner.splits(config(600, 8, List.of()), durations).get(task);
        int count = split == null ? 1 : split.count();
        Set<Integer> used = new HashSet<>();
        seconds.keySet().forEach(name -> used.add(CiShards.bucket(name, count)));
        assertThat("shards of " + count, used.size(), equalTo(count));
    }

    @Test
    public void testYamlFileItemsSplitByYamlFile() {
        CiPartPlanner.Config config = config(400, 8, List.of());
        Map<String, Double> files = new HashMap<>();
        for (int i = 0; i < 40; i++) {
            files.put("api" + i + "/10_basic", 30.0);
        }
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":x:yamlRestTest", 1200.0),
            Map.of(),
            Map.of(":x:yamlRestTest", 0.0),
            Map.of(":x:yamlRestTest", new CiPartPlanner.Items(CiPartAssignment.SplitBy.YAML_FILE, files))
        );
        CiPartAssignment.Split split = CiPartPlanner.splits(config, durations).get(":x:yamlRestTest");
        assertThat(split.by(), equalTo(CiPartAssignment.SplitBy.YAML_FILE));
        assertThat(split.count() >= 3, equalTo(true));
        assertThat(split.count() <= config.maxShards(), equalTo(true));
    }

    @Test
    public void testPinnedAndNeverSplitTasksAreNotPlanned() {
        CiPartPlanner.Config config = new CiPartPlanner.Config(
            2,
            8,
            true,
            0,
            Map.of(":p:test", new CiPartAssignment.Split(3, CiPartAssignment.SplitBy.CLASS)),
            0,
            100,
            8,
            List.of(":n:test")
        );
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":p:test", 1000.0, ":n:test", 1000.0),
            Map.of(),
            Map.of(),
            Map.of(":p:test", classes(2, 500.0, 500.0), ":n:test", classes(2, 500.0, 500.0))
        );
        assertThat(
            CiPartPlanner.splits(config, durations),
            equalTo(Map.of(":p:test", new CiPartAssignment.Split(3, CiPartAssignment.SplitBy.CLASS)))
        );
    }

    @Test
    public void testNoTargetSplitsOnlyPinnedTasks() {
        CiPartPlanner.Config config = new CiPartPlanner.Config(2, 8, true);
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":x:test", 5000.0),
            Map.of(),
            Map.of(),
            Map.of(":x:test", classes(2, 2500.0, 2500.0))
        );
        assertThat(CiPartPlanner.plan(config, durations).splits(), equalTo(Map.of()));
    }

    @Test
    public void testRootsLimitTheSuiteToItsProjects() {
        Map<String, List<String>> roots = Map.of(":a", List.of("releaseTestCheck"), ":new", List.of("releaseTestCheck"));
        CiPartPlanner.Config config = new CiPartPlanner.Config(2, 8, true, 0, Map.of(), 0, 0, 0, List.of(), roots);
        // the suite's jobs also run :other's tasks, which its parts do not own
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(Map.of(":a:test", 100.0, ":other:test", 900.0), Map.of());

        CiPartAssignment assignment = CiPartPlanner.plan(config, durations);

        // a project in the suite without durations is placed too
        assertThat(assignment.projects().keySet(), equalTo(Set.of(":a", ":new")));
        assertThat(assignment.roots(), equalTo(roots));
        assertThat(Arrays.stream(CiPartPlanner.estimatedMinutes(assignment, config, durations)).max().orElse(0), closeTo(100.0 / 60, 1e-9));
    }

    @Test
    public void testRootsKeepTasksOfOtherProjectsFromBeingSplit() {
        Map<String, List<String>> roots = Map.of(":a", List.of("releaseTestCheck"));
        CiPartPlanner.Config config = new CiPartPlanner.Config(2, 8, true, 0, Map.of(), 0, 600, 8, List.of(), roots);
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":a:test", 2000.0, ":other:test", 2000.0),
            Map.of(),
            Map.of(),
            Map.of(":a:test", classes(2, 1000.0, 1000.0), ":other:test", classes(2, 1000.0, 1000.0))
        );

        assertThat(CiPartPlanner.plan(config, durations).splits().keySet(), equalTo(Set.of(":a:test")));
    }

    @Test
    public void testProjectOf() {
        assertThat(CiPartPlanner.projectOf(":server:test"), equalTo(":server"));
        assertThat(CiPartPlanner.projectOf(":test"), equalTo(":"));
    }

    private static CiPartPlanner.Config config(int shardTargetSeconds, int maxShards, List<String> neverSplit) {
        return new CiPartPlanner.Config(2, 8, true, 0, Map.of(), 0, shardTargetSeconds, maxShards, neverSplit);
    }

    private static CiPartPlanner.Config pinned(int parts, int workers, Map<String, CiPartAssignment.Split> splits, int overhead) {
        return new CiPartPlanner.Config(parts, workers, true, 0, splits, overhead, 0, 0, List.of());
    }

    /**
     * Class items with the given durations, named so that with {@code count} shards the i-th item lands in shard
     * {@code i % count}: shard membership comes from a hash of the name, so tests pick names by their bucket.
     */
    private static CiPartPlanner.Items classes(int count, double... seconds) {
        Map<String, Double> items = new HashMap<>();
        int candidate = 0;
        for (int i = 0; i < seconds.length; i++) {
            String name;
            do {
                name = "org.example.Test" + candidate++;
            } while (CiShards.bucket(name, count) != i % count);
            items.put(name, seconds[i]);
        }
        return new CiPartPlanner.Items(CiPartAssignment.SplitBy.CLASS, items);
    }
}
