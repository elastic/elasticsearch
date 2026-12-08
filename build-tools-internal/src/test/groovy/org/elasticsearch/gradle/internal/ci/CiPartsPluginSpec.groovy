/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci

import org.elasticsearch.gradle.fixtures.AbstractProjectBuilderPluginSpec
import org.elasticsearch.gradle.internal.info.BuildParameterExtension
import org.elasticsearch.gradle.internal.info.BuildParameterService
import org.elasticsearch.gradle.internal.util.ParamsUtils
import org.gradle.api.Project
import org.gradle.api.internal.TaskInternal
import org.gradle.api.plugins.JavaPlugin
import org.gradle.api.tasks.testing.Test
import spock.lang.TempDir

class CiPartsPluginSpec extends AbstractProjectBuilderPluginSpec {

    @TempDir
    File workspace

    Project rootProject
    Project project

    @Override
    Class<CiPartsPlugin> getPluginClassUnderTest() {
        return CiPartsPlugin
    }

    def setup() {
        new File(workspace, ".ci/test-parts").mkdirs()
        new File(workspace, CiPartsPlugin.ASSIGNMENT_FILE).text = new CiPartAssignment(3, [(":lib"): 2, (":qa"): 3]).toJson()
        rootProject = buildProject("elasticsearch", null, workspace)
        project = buildProject("lib", rootProject)
        project.pluginManager.apply(JavaPlugin)
        project.tasks.register("internalClusterTest", Test)
        project.tasks.named("check") { dependsOn "internalClusterTest" }
    }

    def "registers one checkPart task per part"() {
        when:
        applyPluginUnderTest(project)

        then:
        (1..3).every { project.tasks.findByName("checkPart$it") != null }
        project.tasks.findByName("checkPart4") == null
    }

    def "only the home part depends on check"() {
        given:
        applyPluginUnderTest(project)

        expect:
        dependencies(1) == [] as Set
        dependencies(2) == [":lib:check"] as Set
        dependencies(3) == [] as Set
    }

    def "the home part also runs assemble when asked to"() {
        given:
        applyPluginUnderTest(project)
        project.extensions.getByType(CiPartsExtension).includeAssemble.set(true)

        expect:
        dependencies(2) == [":lib:check", ":lib:assemble"] as Set
        dependencies(1) == [] as Set
    }

    def "a release build's home part also runs assemble"() {
        given:
        registerBuildParams(false)
        applyPluginUnderTest(project)

        expect:
        dependencies(2).containsAll([":lib:check", ":lib:assemble"])
        dependencies(1).contains(":lib:assemble") == false
        dependencies(3).contains(":lib:assemble") == false
    }

    def "a snapshot build's home part runs check only"() {
        given:
        registerBuildParams(true)
        applyPluginUnderTest(project)

        expect:
        dependencies(2).contains(":lib:check")
        dependencies(2).contains(":lib:assemble") == false
    }

    def "a project missing from the assignment goes to the part its path hashes to"() {
        given:
        def other = buildProject("other", rootProject)
        applyPluginUnderTest(other)
        def assignment = CiPartAssignment.parse(new File(workspace, CiPartsPlugin.ASSIGNMENT_FILE).text)
        int home = assignment.homePart(":other")

        expect:
        assignment.places(":other") == false
        (1..3).findAll { part -> dependencies(other, part).contains(":other:check") } == [home]
    }

    def "test tasks run when the project's home part is requested"() {
        given:
        project.gradle.startParameter.taskNames = ["checkPart2", ":qa:checkPart3"]
        applyPluginUnderTest(project)

        expect:
        project.tasks.withType(Test).every { runs(it) }
    }

    def "test tasks are skipped when only other parts are requested"() {
        given:
        // e.g. another project's check depends on this project's test tasks, and that project runs in part 3
        project.gradle.startParameter.taskNames = ["checkPart1", "checkPart3"]
        applyPluginUnderTest(project)

        expect:
        project.tasks.withType(Test).every { runs(it) == false }
        // other work still runs wherever something depends on it
        runs(project.tasks.getByName("compileJava"))
    }

    def "test tasks are not touched when no part is requested"() {
        given:
        project.gradle.startParameter.taskNames = ["check"]
        applyPluginUnderTest(project)

        expect:
        project.tasks.withType(Test).every { runs(it) }
    }

    def "requested parts are read from part task names with or without a project path"() {
        expect:
        CiPartsPlugin.requestedParts(["checkPart1", ":server:checkPart10", "check", "checkPartX", "precheckPart2x"]) == [1, 10] as Set
    }

    /** Registers the build parameters service that elasticsearch.global-build-info registers in real builds. */
    private void registerBuildParams(boolean snapshotBuild) {
        BuildParameterExtension params = Stub(BuildParameterExtension) {
            getSnapshotBuild() >> snapshotBuild
        }
        project.gradle.sharedServices.registerIfAbsent(ParamsUtils.BUILD_PARAMS_SERVICE_NAME, BuildParameterService) { spec ->
            spec.parameters.buildParams.set(params)
        }
    }

    private static boolean runs(task) {
        return (task as TaskInternal).onlyIf.isSatisfiedBy(task as TaskInternal)
    }

    private Set<String> dependencies(int part) {
        return dependencies(project, part)
    }

    private static Set<String> dependencies(Project p, int part) {
        def task = p.tasks.getByName("checkPart$part")
        return task.taskDependencies.getDependencies(task).collect { it.path } as Set
    }
}
