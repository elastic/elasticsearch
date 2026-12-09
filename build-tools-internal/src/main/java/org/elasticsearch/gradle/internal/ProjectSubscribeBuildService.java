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
     * The filling of this map depends on the order of #registerProjectForTopic being called.
     * This is usually done during configuration phase, but we do not enforce yet the time of this method call.
     * */
    private final Map<String, Set<String>> versionsByTopic = new ConcurrentHashMap<>();

    @Inject
    public ProjectSubscribeBuildService(ProviderFactory providerFactory) {
        this.providerFactory = providerFactory;
    }

    /**
     * Returning a provider so the evaluation of the map value is deferred to when the provider is queried.
     * The value lists the projects registered so far, sorted by path.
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
