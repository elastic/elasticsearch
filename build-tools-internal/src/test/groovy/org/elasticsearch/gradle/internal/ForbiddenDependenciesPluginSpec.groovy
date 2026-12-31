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
import org.gradle.api.Project
import org.gradle.api.plugins.JavaPlugin
import spock.lang.TempDir

class ForbiddenDependenciesPluginSpec extends AbstractProjectBuilderPluginSpec {

    @Override
    Class<ForbiddenDependenciesPlugin> getPluginClassUnderTest() {
        return ForbiddenDependenciesPlugin
    }

    @TempDir
    File repoDir

    Project root

    def setup() {
        root = buildProject("root")
        // Minimal maven repo: resolving metadata is enough to trigger the eachDependency rule, no jar is needed.
        publishPom("com.google.guava", "guava")
        publishPom("org.example", "allowed")
    }

    def "compile classpaths reject forbidden dependency groups"() {
        given:
        def project = javaProject(buildProject("lib", root))
        project.dependencies.add("implementation", "com.google.guava:guava:1.0")

        when:
        project.configurations.compileClasspath.resolvedConfiguration.firstLevelModuleDependencies

        then:
        def e = thrown(Exception)
        rootCauseMessage(e).contains("Dependency 'com.google.guava:guava' on configuration 'compileClasspath' is not allowed")
    }

    def "test compile classpath rejects forbidden dependency groups"() {
        given:
        def project = javaProject(buildProject("lib", root))
        project.dependencies.add("testImplementation", "com.google.guava:guava:1.0")

        when:
        project.configurations.testCompileClasspath.resolvedConfiguration.firstLevelModuleDependencies

        then:
        def e = thrown(Exception)
        rootCauseMessage(e).contains("on configuration 'testCompileClasspath' is not allowed")
    }

    def "other dependencies are allowed"() {
        given:
        def project = javaProject(buildProject("lib", root))
        project.dependencies.add("implementation", "org.example:allowed:1.0")

        expect:
        project.configurations.compileClasspath.incoming.resolutionResult.allDependencies.every { it.requested.displayName == "org.example:allowed:1.0" }
    }

    def "build-tools and test fixtures are exempt"() {
        given:
        def buildTools = javaProject(buildProject("build-tools", root))
        buildTools.dependencies.add("implementation", "com.google.guava:guava:1.0")
        def test = buildProject("test", root)
        def fixtures = buildProject("fixtures", test)
        def fixture = javaProject(buildProject("my-fixture", fixtures))
        fixture.dependencies.add("implementation", "com.google.guava:guava:1.0")

        expect:
        // ":build-tools" is a sibling of root only when its parent is root: path is ":build-tools"
        buildTools.path == ":build-tools"
        fixture.path == ":test:fixtures:my-fixture"
        buildTools.configurations.compileClasspath.incoming.resolutionResult.allDependencies.size() == 1
        fixture.configurations.compileClasspath.incoming.resolutionResult.allDependencies.size() == 1
    }

    private Project javaProject(Project project) {
        project.repositories.maven { it.url = repoDir.toURI() }
        project.pluginManager.apply(JavaPlugin)
        applyPluginUnderTest(project)
        return project
    }

    private void publishPom(String group, String name) {
        def dir = new File(repoDir, "${group.replace('.', '/')}/${name}/1.0")
        dir.mkdirs()
        new File(dir, "${name}-1.0.pom").text =
            "<project><modelVersion>4.0.0</modelVersion><groupId>${group}</groupId><artifactId>${name}</artifactId><version>1.0</version></project>"
    }

    private static String rootCauseMessage(Throwable t) {
        def messages = []
        while (t != null) {
            messages << t.message
            t = t.cause
        }
        return messages.join(" | ")
    }
}
