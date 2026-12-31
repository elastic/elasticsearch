/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import org.gradle.api.GradleException;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.artifacts.Configuration;

import java.util.List;

/**
 * Fails resolution of the compile classpaths of a Java project if they contain dependencies we do not want to be usable within
 * Elasticsearch. Applied per project (no cross-project access).
 */
public class ForbiddenDependenciesPlugin implements Plugin<Project> {

    // we do not want any of these dependencies on the compilation classpath because they could then be used within Elasticsearch
    private static final List<String> FORBIDDEN_DEPENDENCY_GROUPS = List.of("com.google.guava");

    @Override
    public void apply(Project project) {
        if (project.getPath().startsWith(":test:fixtures:") || project.getPath().equals(":build-tools")) {
            // fixtures are allowed to use whatever dependencies they want...
            return;
        }
        project.getPluginManager().withPlugin("java", p -> {
            checkDeps(project.getConfigurations().getByName("compileClasspath"));
            checkDeps(project.getConfigurations().getByName("testCompileClasspath"));
        });
    }

    private static void checkDeps(Configuration configuration) {
        configuration.getResolutionStrategy().eachDependency(details -> {
            String group = details.getTarget().getGroup();
            if (FORBIDDEN_DEPENDENCY_GROUPS.contains(group)) {
                throw new GradleException(
                    "Dependency '"
                        + group
                        + ":"
                        + details.getTarget().getName()
                        + "' on configuration '"
                        + configuration.getName()
                        + "' is not allowed. If it is needed as a transitive dependency, try adding it to the runtime classpath"
                );
            }
        });
    }
}
