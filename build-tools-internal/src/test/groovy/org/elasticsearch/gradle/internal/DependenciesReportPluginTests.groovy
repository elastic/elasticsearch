/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal

import org.elasticsearch.gradle.fixtures.AbstractProjectBuilderPluginSpec
import org.gradle.api.Plugin
import org.gradle.api.artifacts.ProjectDependency

class DependenciesReportPluginTests extends AbstractProjectBuilderPluginSpec {

    @Override
    Class<? extends Plugin> getPluginClassUnderTest() {
        return DependenciesReportPlugin.class
    }

    def "depends on every other project and registers the report task"() {
        given:
        def root = buildProject("root")
        buildProject("a", root)
        buildProject("c", buildProject("b", root))
        def project = buildProject("self", root)
        // the settings plugin normally registers the service ; seed it directly since ProjectBuilder has no settings phase
        project.gradle.sharedServices.registerIfAbsent(ProjectDirectoriesService.NAME, ProjectDirectoriesService) {
            it.parameters.projectDirs.set([":": new File("/r"), ":a": new File("/r/a"), ":b:c": new File("/r/b/c"), (project.path): new File("/r/self")])
        }

        when:
        applyPluginUnderTest(project)

        then:
        project.tasks.findByName("generateDependenciesReport") instanceof DependenciesReportTask
        project.configurations.dependencyInfos.dependencies.withType(ProjectDependency)*.path.sort() == [":a", ":b:c"]
    }

    def "only no-dependency-info failures are expected skips"() {
        expect:
        DependenciesReportTask.isExpectedSkip(message) == expected

        where:
        message                                                                  | expected
        "No matching variant of project ':libs' was found"                      | true
        "However we cannot choose between the following variants of ':docs'"    | true
        "No variants of project ':x' match the consumer attributes"             | true
        "No matching variant, variant dependenciesInfoFiles is incompatible"    | false
        "Could not resolve project ':x': timeout"                                | false
    }
}
