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
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ProjectSubscribeBuildServiceTests {

    private static final int PROJECTS = 32;
    private static final int ROUNDS = 200;

    /**
     * Under Isolated Projects, Gradle configures projects in parallel, so plugins of several projects register with the
     * shared service at the same time. Every registration must be kept, and none may fail.
     */
    @Test
    public void testKeepsEveryProjectRegisteredConcurrently() throws Exception {
        Project root = ProjectBuilder.builder().build();
        List<Project> projects = new ArrayList<>();
        for (int i = 0; i < PROJECTS; i++) {
            projects.add(ProjectBuilder.builder().withName("p" + i).withParent(root).build());
        }
        ProjectSubscribeBuildService service = root.getPlugins().apply(ProjectSubscribeServicePlugin.class).getService().get();

        ExecutorService executor = Executors.newFixedThreadPool(PROJECTS);
        try {
            for (int round = 0; round < ROUNDS; round++) {
                // a new topic every round, so the threads also race to create the topic's entry
                String topic = "topic-" + round;
                CyclicBarrier start = new CyclicBarrier(PROJECTS);
                List<Future<?>> registrations = new ArrayList<>();
                for (Project project : projects) {
                    registrations.add(executor.submit(() -> {
                        start.await();
                        service.registerProjectForTopic(topic, project);
                        return null;
                    }));
                }
                for (Future<?> registration : registrations) {
                    registration.get(30, TimeUnit.SECONDS);
                }
                Collection<String> registered = service.getProjectsByTopic(topic).get();
                assertEquals("projects registered for " + topic, PROJECTS, registered.size());
                for (Project project : projects) {
                    assertTrue(registered.contains(project.getPath()));
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }
}
