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

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

public class CiPartAssignmentTests {

    private final CiPartAssignment assignment = new CiPartAssignment(
        4,
        Map.of(":server", 3, ":x", 1),
        Map.of(":x:yamlRestTest", new CiPartAssignment.Split(3, CiPartAssignment.SplitBy.YAML_FILE)),
        Map.of(":x:yamlRestTest#0", 1, ":x:yamlRestTest#1", 4, ":x:yamlRestTest#2", 1)
    );

    @Test
    public void testListedProjectsWin() {
        assertThat(assignment.homePart(":server"), equalTo(3));
        assertThat(assignment.homePart(":x"), equalTo(1));
        assertThat(assignment.places(":server"), equalTo(true));
    }

    @Test
    public void testUnknownProjectsFallBackToTheHash() {
        assertThat(assignment.places(":new"), equalTo(false));
        assertThat(assignment.homePart(":new"), equalTo(1 + CiShards.bucket(":new", 4)));
    }

    @Test
    public void testShardsRunInTheirListedParts() {
        assertThat(assignment.partOfShard(":x:yamlRestTest", 1), equalTo(4));
        assertThat(assignment.shardsInParts(":x:yamlRestTest", Set.of(1)), equalTo(Set.of(0, 2)));
        assertThat(assignment.shardsInParts(":x:yamlRestTest", Set.of(2, 3)), equalTo(Set.of()));
        assertThat(assignment.shardsInParts(":x:yamlRestTest", Set.of(1, 4)), equalTo(Set.of(0, 1, 2)));
        // a task that is not split has no shards
        assertThat(assignment.shardsInParts(":server:test", Set.of(1, 2, 3, 4)), equalTo(Set.of()));
    }

    @Test
    public void testUnlistedShardsFallBackToTheHash() {
        CiPartAssignment unlisted = new CiPartAssignment(
            4,
            Map.of(),
            Map.of(":x:test", new CiPartAssignment.Split(2, CiPartAssignment.SplitBy.CLASS)),
            Map.of()
        );
        assertThat(unlisted.partOfShard(":x:test", 1), equalTo(1 + CiShards.bucket(":x:test#1", 4)));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsShardsOutOfRange() {
        new CiPartAssignment(2, Map.of(), Map.of(), Map.of(":x:test#0", 3));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsASplitIntoOneShard() {
        new CiPartAssignment.Split(1, CiPartAssignment.SplitBy.CLASS);
    }

    @Test
    public void testRootTasksComeFromTheRootsWhenTheSuiteListsItsProjects() {
        assertThat(assignment.rootTasks(":server", "check"), equalTo(List.of("check")));
        assertThat(assignment.rootTasks(":server", null), equalTo(List.of()));
        CiPartAssignment listed = new CiPartAssignment(2, Map.of(":a", 1), Map.of(), Map.of(), Map.of(":a", List.of("x", "y")));
        assertThat(listed.rootTasks(":a", null), equalTo(List.of("x", "y")));
        assertThat(listed.rootTasks(":b", null), equalTo(List.of()));
        assertThat(CiPartAssignment.parse(listed.toJson()), equalTo(listed));
        // an assignment without roots does not write them
        assertThat(assignment.toJson().contains("roots"), equalTo(false));
    }

    @Test
    public void testRoundTripsThroughJson() {
        String json = assignment.toJson();
        assertThat(json.contains(CiPartAssignment.COMMENT), equalTo(true));
        assertThat(CiPartAssignment.parse(json), equalTo(assignment));
    }

    @Test
    public void testForksRoundTripAndDefaultToOne() {
        CiPartAssignment withForks = new CiPartAssignment(
            2,
            Map.of(":a", 1),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(":a:javaRestTest", 3),
            List.of(8, 2, 1)
        );
        assertThat(withForks.forksOf(":a:javaRestTest"), equalTo(3));
        // a task the planner did not size gets the least weight
        assertThat(withForks.forksOf(":a:yamlRestTest"), equalTo(1));
        assertThat(CiPartAssignment.parse(withForks.toJson()), equalTo(withForks));
        // an assignment without a fork budget writes neither
        assertThat(assignment.toJson().contains("fork"), equalTo(false));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsMoreForksThanTheBudgetHasLayers() {
        new CiPartAssignment(2, Map.of(), Map.of(), Map.of(), Map.of(), Map.of(":a:javaRestTest", 3), List.of(8, 2));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsForksWithoutABudget() {
        new CiPartAssignment(2, Map.of(), Map.of(), Map.of(), Map.of(), Map.of(":a:javaRestTest", 1), List.of());
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsAnEmptyBudgetLayer() {
        new CiPartAssignment(2, Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), List.of(8, 0));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsPartsOutOfRange() {
        new CiPartAssignment(2, Map.of(":server", 3));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsNonPositivePartCount() {
        new CiPartAssignment(0, Map.of());
    }
}
