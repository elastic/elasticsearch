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
import org.gradle.api.Project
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
        new File(workspace, CiPartsPlugin.ASSIGNMENT_FILE).text = new CiPartAssignment(
            3,
            [(":lib:yamlRestTest"): new CiPartAssignment.Split(2, CiPartAssignment.SplitBy.YAML_FILE)],
            [(":lib:test"): 1, (":lib:internalClusterTest"): 2, (":lib:yamlRestTest#0"): 2, (":lib:yamlRestTest#1"): 3],
            [(":lib"): 3]
        ).toJson()
        rootProject = buildProject("elasticsearch", null, workspace)
        project = buildProject("lib", rootProject)
        project.pluginManager.apply(JavaPlugin)
        def ict = project.tasks.register("internalClusterTest", Test)
        def yaml = project.tasks.register("yamlRestTest", Test)
        // test tasks behind a lifecycle task are still placed individually
        def aggregate = project.tasks.register("restTests") { dependsOn yaml }
        project.tasks.named("check") { dependsOn ict, aggregate }
        project.tasks.register("precommitThing") { doLast {} }
        project.tasks.named("check") { dependsOn "precommitThing" }
    }

    def "registers one checkPart task per part"() {
        when:
        applyPluginUnderTest(project)

        then:
        (1..3).every { project.tasks.findByName("checkPart$it") != null }
        project.tasks.findByName("checkPart4") == null
    }

    def "each part depends on its share of check"() {
        given:
        applyPluginUnderTest(project)

        expect:
        names(1) == [":lib:test"] as Set
        names(2) == [":lib:internalClusterTest", ":lib:yamlRestTest"] as Set
        // the home part also runs the non-test check work
        names(3) == [":lib:yamlRestTest", ":lib:precommitThing"] as Set
    }

    def "home part runs assemble when requested"() {
        given:
        applyPluginUnderTest(project)
        project.extensions.getByType(CiPartsExtension).includeAssemble.set(true)

        expect:
        names(3).contains(":lib:assemble")
        names(1).contains(":lib:assemble") == false
    }

    def "the union of all parts is exactly what check runs"() {
        given:
        applyPluginUnderTest(project)
        def check = project.tasks.getByName("check")

        expect:
        (names(1) + names(2) + names(3)) == [":lib:test", ":lib:internalClusterTest", ":lib:yamlRestTest", ":lib:precommitThing"] as Set
    }

    def "every test task runs in exactly the parts the assignment gives it"() {
        given:
        // not in the assignment, so placed by the stable hash of its path
        project.tasks.register("javaRestTest", Test)
        project.tasks.named("check") { dependsOn "javaRestTest" }
        applyPluginUnderTest(project)
        def assignment = service().assignment()
        def partsOf = { String path -> (1..3).findAll { names(it).contains(path) } }

        expect:
        partsOf(":lib:test") == [1]
        partsOf(":lib:internalClusterTest") == [2]
        // split tasks run in every part that holds one of their shards
        partsOf(":lib:yamlRestTest") == [2, 3]
        partsOf(":lib:javaRestTest") == [assignment.partOfTest(":lib:javaRestTest")]
    }

    def "test tasks missing from the assignment are reported once with the part they run in"() {
        given:
        project.tasks.register("javaRestTest", Test)
        project.tasks.named("check") { dependsOn "javaRestTest" }
        applyPluginUnderTest(project)
        (1..3).each { names(it) }
        // resolving a part's dependencies again does not report the task again
        names(1)

        expect:
        service().unassignedTestTasks() == [(":lib:javaRestTest"): service().assignment().partOfTest(":lib:javaRestTest")]
    }

    def "tasks of other projects are added as a whole to the home part without looking into them"() {
        given:
        def other = buildProject("other", rootProject)
        def otherTest = other.tasks.register("test", Test)
        def otherWork = other.tasks.register("work") { doLast {} }
        def otherLifecycle = other.tasks.register("verify") { dependsOn otherTest, otherWork }
        project.tasks.named("check") { dependsOn otherLifecycle }
        applyPluginUnderTest(project)

        expect:
        // inspecting another project's tasks would break isolated projects; Gradle still runs what the lifecycle task depends on
        names(3).contains(":other:verify")
        (names(1) + names(2) + names(3)).intersect([":other:test", ":other:work"]).isEmpty()
        (names(1) + names(2)).contains(":other:verify") == false
    }

    private CiPartsBuildService service() {
        return project.gradle.sharedServices.registrations.getByName("ciParts").service.get() as CiPartsBuildService
    }

    private Set<String> names(int part) {
        def task = project.tasks.getByName("checkPart$part")
        return task.taskDependencies.getDependencies(task).collect { it.path } as Set
    }
}
