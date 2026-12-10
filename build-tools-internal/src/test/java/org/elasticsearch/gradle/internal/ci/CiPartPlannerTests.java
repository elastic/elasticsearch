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
