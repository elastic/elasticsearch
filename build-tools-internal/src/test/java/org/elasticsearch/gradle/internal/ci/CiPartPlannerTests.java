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
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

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
    public void testHeavyTestLimitSpreadsClusterTestsAcrossParts() {
        // with enough workers, four 600 s cluster test projects would finish as fast on one part as on two; with a limit of
        // two cluster tests at a time per part, one part would take 20 minutes, so the planner spreads them two and two
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(
            Map.of(":a:javaRestTest", 600.0, ":b:javaRestTest", 600.0, ":c:javaRestTest", 600.0, ":d:javaRestTest", 600.0),
            Map.of()
        );
        CiPartPlanner.Config limited = new CiPartPlanner.Config(2, 16, true, 2);
        CiPartAssignment assignment = CiPartPlanner.plan(limited, durations);
        for (double minutes : CiPartPlanner.estimatedMinutes(assignment, limited, durations)) {
            assertThat(minutes, equalTo(10.0));
        }
        // unit tests are not limited
        CiPartPlanner.Durations unitTests = new CiPartPlanner.Durations(Map.of(":a:test", 600.0, ":b:test", 600.0, ":c:test", 600.0), Map.of());
        CiPartAssignment single = new CiPartAssignment(1, Map.of(":a", 1, ":b", 1, ":c", 1));
        assertThat(CiPartPlanner.estimatedMinutes(single, new CiPartPlanner.Config(1, 16, true, 2), unitTests)[0], equalTo(10.0));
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
        return new CiPartPlanner.Config(parts, 8, true, 0, Map.of(), List.of(), leases, forkBudget, forkTargetSeconds);
    }

    private static CiPartPlanner.Durations leaseDurations(
        Map<String, Double> tests,
        Map<String, Double> leases,
        Map<String, Integer> classes
    ) {
        return new CiPartPlanner.Durations(tests, Map.of(), Map.of(), leases, classes);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsNonPositiveWorkers() {
        new CiPartPlanner.Config(2, 0, false);
    }

    @Test
    public void testRootsLimitTheSuiteToItsProjects() {
        Map<String, List<String>> roots = Map.of(":a", List.of("releaseTestCheck"), ":new", List.of("releaseTestCheck"));
        CiPartPlanner.Config config = new CiPartPlanner.Config(2, 8, true, 0, roots);
        // the suite's jobs also run :other's tasks, which its parts do not own
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(Map.of(":a:test", 100.0, ":other:test", 900.0), Map.of());

        CiPartAssignment assignment = CiPartPlanner.plan(config, durations);

        // a project in the suite without durations is placed too
        assertThat(assignment.projects().keySet(), equalTo(Set.of(":a", ":new")));
        assertThat(assignment.roots(), equalTo(roots));
        assertThat(Arrays.stream(CiPartPlanner.estimatedMinutes(assignment, config, durations)).max().orElse(0), closeTo(100.0 / 60, 1e-9));
    }

    @Test
    public void testPlacesListedProjectsWithoutDurationsAtNoCost() {
        CiPartPlanner.Config config = CiPartPlanner.parseConfig("""
            { "parts": 2, "workers": 1, "parallelProjectTasks": true, "placeWithoutDurations": [":nothing-measured"] }
            """);
        CiPartPlanner.Durations durations = new CiPartPlanner.Durations(Map.of(":a:bwcTest", 300.0, ":b:bwcTest", 100.0), Map.of());

        CiPartAssignment assignment = CiPartPlanner.plan(config, durations);

        // the listed project is placed, on the part that finishes first, and changes nothing else
        assertThat(assignment.projects().keySet(), equalTo(Set.of(":a", ":b", ":nothing-measured")));
        assertThat(assignment.homePart(":nothing-measured"), equalTo(assignment.homePart(":b")));
        CiPartAssignment without = CiPartPlanner.plan(new CiPartPlanner.Config(2, 1, true), durations);
        assertThat(without.places(":nothing-measured"), equalTo(false));
        assertThat(without.homePart(":a"), equalTo(assignment.homePart(":a")));
        assertThat(without.homePart(":b"), equalTo(assignment.homePart(":b")));
        assertThat(
            CiPartPlanner.estimatedMinutes(assignment, config, durations),
            equalTo(CiPartPlanner.estimatedMinutes(without, config, durations))
        );
    }

    @Test
    public void testProjectOf() {
        assertThat(CiPartPlanner.projectOf(":server:test"), equalTo(":server"));
        assertThat(CiPartPlanner.projectOf(":test"), equalTo(":"));
    }
}
