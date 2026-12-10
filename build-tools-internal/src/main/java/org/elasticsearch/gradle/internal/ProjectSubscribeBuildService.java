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
import org.gradle.api.provider.Provider;
import org.gradle.api.provider.ProviderFactory;
import org.gradle.api.services.BuildService;
import org.gradle.api.services.BuildServiceParameters;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;

import javax.inject.Inject;

public abstract class ProjectSubscribeBuildService implements BuildService<BuildServiceParameters.None> {

    private final ProviderFactory providerFactory;

    /**
     * Paths of the projects registered for each topic. Registrations with #registerProjectForTopic can happen
     * concurrently and in any order, for example when projects are configured in parallel under isolated
     * projects. The paths of a topic are kept sorted, so the order of registration does not change what
     * #getProjectsByTopic returns.
     * */
    private final Map<String, Set<String>> versionsByTopic = new ConcurrentHashMap<>();

    @Inject
    public ProjectSubscribeBuildService(ProviderFactory providerFactory) {
        this.providerFactory = providerFactory;
    }

    /**
     * Returning a provider so the list of projects is only built when the provider is queried.
     * Each query returns the projects registered at that moment, sorted by path. A project that registers
     * later is not added to a value that was already returned.
     * */
    public Provider<Collection<String>> getProjectsByTopic(String topic) {
        return providerFactory.provider(() -> List.copyOf(projectsFor(topic)));
    }

    public void registerProjectForTopic(String topic, Project project) {
        projectsFor(topic).add(project.getPath());
    }

    private Set<String> projectsFor(String topic) {
        return versionsByTopic.computeIfAbsent(topic, k -> new ConcurrentSkipListSet<>());
    }
}
