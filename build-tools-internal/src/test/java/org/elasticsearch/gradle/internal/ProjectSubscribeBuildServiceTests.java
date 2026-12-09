/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import org.gradle.api.Project;
import org.gradle.testfixtures.ProjectBuilder;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.Assert.assertEquals;

public class ProjectSubscribeBuildServiceTests {

    private Project root;
    private ProjectSubscribeBuildService service;

    @Before
    public void setUp() {
        root = ProjectBuilder.builder().build();
        service = root.getPlugins().apply(ProjectSubscribeServicePlugin.class).getService().get();
    }

    @Test
    public void testListsTheProjectsOfATopicInPathOrder() {
        Project zulu = child("zulu");
        Project alpha = child("alpha");
        Project mike = child("mike");

        service.registerProjectForTopic("topic", zulu);
        service.registerProjectForTopic("topic", alpha);
        service.registerProjectForTopic("topic", mike);

        assertEquals(List.of(":alpha", ":mike", ":zulu"), List.copyOf(service.getProjectsByTopic("topic").get()));
    }

    /**
     * With parallel configuration, as under isolated projects, Gradle applies plugins to several projects at
     * once, so projects register for topics, including topics nobody has registered for yet, concurrently.
     */
    @Test
    public void testKeepsEveryProjectRegisteredConcurrently() throws Exception {
        int threads = 8;
        int projectsPerThread = 8;
        int topics = 200;
        List<Project> projects = new ArrayList<>();
        for (int i = 0; i < threads * projectsPerThread; i++) {
            projects.add(child(String.format("p%03d", i)));
        }

        CyclicBarrier start = new CyclicBarrier(threads);
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> registrations = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                List<Project> own = projects.subList(t * projectsPerThread, (t + 1) * projectsPerThread);
                registrations.add(executor.submit(() -> {
                    start.await();
                    for (int topic = 0; topic < topics; topic++) {
                        for (Project project : own) {
                            service.registerProjectForTopic("topic-" + topic, project);
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> registration : registrations) {
                registration.get();
            }
        } finally {
            executor.shutdownNow();
        }

        List<String> expected = projects.stream().map(Project::getPath).toList();
        for (int topic = 0; topic < topics; topic++) {
            Collection<String> registered = service.getProjectsByTopic("topic-" + topic).get();
            assertEquals("topic-" + topic, expected, List.copyOf(registered));
        }
    }

    private Project child(String name) {
        return ProjectBuilder.builder().withParent(root).withName(name).build();
    }
}
