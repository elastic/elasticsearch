/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.gradle.api.Project;
import org.gradle.testfixtures.ProjectBuilder;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.file.Files;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class GenerateCiPartAssignmentTaskTests {

    @Rule
    public TemporaryFolder temp = new TemporaryFolder();

    @Test
    public void testGeneratesAssignmentFromConfigAndDurations() throws Exception {
        File dir = temp.newFolder();
        File config = new File(dir, "config.json");
        File durations = new File(dir, "durations.json");
        File output = new File(dir, "assignment.json");
        Files.writeString(config.toPath(), """
            { "parts": 2, "workers": 4 }
            """);
        Files.writeString(durations.toPath(), """
            { "source": "ignored", "tests": { ":server:test": 600, ":x:internalClusterTest": 590, ":a:test": 20 },
              "projects": { ":server": 120 } }
            """);
        Project project = ProjectBuilder.builder().withProjectDir(dir).build();
        GenerateCiPartAssignmentTask task = project.getTasks().register("gen", GenerateCiPartAssignmentTask.class, t -> {
            t.getConfigFile().set(config);
            t.getDurationsFile().set(durations);
            t.getAssignmentFile().set(output);
        }).get();

        task.generate();

        CiPartAssignment assignment = CiPartAssignment.parse(Files.readString(output.toPath()));
        assertThat(assignment.parts(), equalTo(2));
        assertThat(assignment.homePart(":server"), not(equalTo(assignment.homePart(":x"))));
        assertThat(assignment.places(":a"), equalTo(true));
        assertThat(Files.readString(output.toPath()).contains(CiPartAssignment.COMMENT), equalTo(true));
    }

    @Test
    public void testLeavesOutProjectsThatAreNotInTheBuild() throws Exception {
        File dir = temp.newFolder();
        File config = new File(dir, "config.json");
        File durations = new File(dir, "durations.json");
        File output = new File(dir, "assignment.json");
        Files.writeString(config.toPath(), """
            { "parts": 2, "workers": 4 }
            """);
        Files.writeString(durations.toPath(), """
            { "source": "ignored", "tests": { ":server:test": 600, ":gone:test": 590, ":renamed:qa:javaRestTest": 30 },
              "projects": { ":": 5, ":server": 120, ":gone": 10 } }
            """);
        Project project = ProjectBuilder.builder().withProjectDir(dir).build();
        GenerateCiPartAssignmentTask task = project.getTasks().register("gen", GenerateCiPartAssignmentTask.class, t -> {
            t.getConfigFile().set(config);
            t.getDurationsFile().set(durations);
            t.getAssignmentFile().set(output);
            t.getProjectPaths().set(Set.of(":", ":server", ":renamed"));
        }).get();

        task.generate();

        CiPartAssignment assignment = CiPartAssignment.parse(Files.readString(output.toPath()));
        assertThat(assignment.places(":server"), equalTo(true));
        assertThat(assignment.places(":gone"), equalTo(false));
        assertThat(assignment.places(":renamed:qa"), equalTo(false));
    }

    @Test
    public void testFiltersEveryMapByProject() {
        Set<String> gone = new TreeSet<>();
        String json = GenerateCiPartAssignmentTask.withoutOtherProjects("""
            { "source": "s", "tests": { ":a:test": 1, ":b:v{V}#bwcTest": 2 }, "projects": { ":": 1, ":b": 2 },
              "items": { ":b:test": { "by": "class", "seconds": { "x": 1 } } } }
            """, Set.of(":", ":a"), gone);
        assertThat(json, equalTo("""
            {"source":"s","tests":{":a:test":1},"projects":{":":1},"items":{}}"""));
        assertThat(gone, equalTo(Set.of(":b")));
    }
}
