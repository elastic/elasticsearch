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

import static org.elasticsearch.gradle.internal.ci.CiPartAssignment.Split
import static org.elasticsearch.gradle.internal.ci.CiPartAssignment.SplitBy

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
            [(":lib"): 2, (":qa"): 3],
            [
                (":lib:internalClusterTest"): new Split(3, SplitBy.CLASS),
                (":lib:yamlRestTest"): new Split(2, SplitBy.YAML_FILE),
                // removed or renamed since the assignment was generated
                (":lib:gone"): new Split(2, SplitBy.CLASS)
            ],
            [
                (":lib:internalClusterTest#0"): 1,
                (":lib:internalClusterTest#1"): 2,
                (":lib:internalClusterTest#2"): 3,
                (":lib:yamlRestTest#0"): 1,
                (":lib:yamlRestTest#1"): 3,
                (":lib:gone#0"): 1,
                (":lib:gone#1"): 3
            ]
        ).toJson()
        rootProject = buildProject("elasticsearch", null, workspace)
        project = buildProject("lib", rootProject)
        project.pluginManager.apply(JavaPlugin)
        project.tasks.register("internalClusterTest", Test)
        project.tasks.register("yamlRestTest", Test)
        project.tasks.named("check") { dependsOn "internalClusterTest", "yamlRestTest" }
    }

    def "registers one checkPart task per part"() {
        when:
        applyPluginUnderTest(project)

        then:
        (1..3).every { project.tasks.findByName("checkPart$it") != null }
        project.tasks.findByName("checkPart4") == null
    }

    def "the home part depends on check, every part on the split test tasks it holds shards of"() {
        given:
        applyPluginUnderTest(project)

        expect:
        dependencies(1) == [":lib:internalClusterTest", ":lib:yamlRestTest"] as Set
        dependencies(2) == [":lib:check", ":lib:internalClusterTest"] as Set
        dependencies(3) == [":lib:internalClusterTest", ":lib:yamlRestTest"] as Set
    }

    def "the home part also runs assemble when asked to"() {
        given:
        applyPluginUnderTest(project)
        project.extensions.getByType(CiPartsExtension).includeAssemble.set(true)

        expect:
        dependencies(2).contains(":lib:assemble")
        dependencies(1).contains(":lib:assemble") == false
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

    def "test tasks that are not split run when the project's home part is requested"() {
        given:
        project.gradle.startParameter.taskNames = ["checkPart2", ":qa:checkPart3"]
        applyPluginUnderTest(project)

        expect:
        runs(project.tasks.getByName("test"))
    }

    def "test tasks that are not split are skipped when only other parts are requested"() {
        given:
        // e.g. another project's check depends on this project's test tasks, and that project runs in part 3
        project.gradle.startParameter.taskNames = ["checkPart1", "checkPart3"]
        applyPluginUnderTest(project)

        expect:
        runs(project.tasks.getByName("test")) == false
        // other work still runs wherever something depends on it
        runs(project.tasks.getByName("compileJava"))
    }

    def "split test tasks only run the shards of the requested parts"() {
        given:
        project.gradle.startParameter.taskNames = ["checkPart1"]
        applyPluginUnderTest(project)
        def ict = project.tasks.getByName("internalClusterTest")
        def yaml = project.tasks.getByName("yamlRestTest")

        expect:
        runs(ict)
        ict.inputs.properties["ciShards"] == "CLASS=3:0"
        runs(yaml)
        yaml.inputs.properties["ciShards"] == "YAML_FILE=2:0"
        yaml.systemProperties["tests.rest.shard"] == "2:0"
    }

    def "a split test task is skipped in requested parts that hold none of its shards"() {
        given:
        // the home part reaches the yaml suite through check, but its shards run in parts 1 and 3
        project.gradle.startParameter.taskNames = ["checkPart2"]
        applyPluginUnderTest(project)

        expect:
        runs(project.tasks.getByName("yamlRestTest")) == false
        project.tasks.getByName("internalClusterTest").inputs.properties["ciShards"] == "CLASS=3:1"
    }

    def "split test tasks run whole when every shard is requested or no part is"() {
        given:
        project.gradle.startParameter.taskNames = taskNames
        applyPluginUnderTest(project)
        def yaml = project.tasks.getByName("yamlRestTest")

        expect:
        runs(yaml)
        yaml.systemProperties["tests.rest.shard"] == null
        yaml.inputs.properties["ciShards"] == null

        where:
        taskNames << [["checkPart1", "checkPart3"], ["check"]]
    }

    def "class shards keep each class and its nested classes in exactly one shard"() {
        given:
        def classesDir = new File(workspace, "classes")
        def names = (0..<300).collect { "org/foo/Foo${it}IT" }
        names.each {
            new File(classesDir, "${it}.class").with { parentFile.mkdirs(); text = "" }
            new File(classesDir, "${it}\$Inner.class").text = ""
        }
        new File(classesDir, "org/foo/resource.txt").text = ""

        when:
        def kept = (0..<3).collect { shard ->
            project.fileTree(classesDir).matching { exclude(new ClassShardSpec(3, [shard] as Set)) }.files
                .collect { classesDir.toPath().relativize(it.toPath()).toString() } as Set
        }

        then:
        // every class file is kept by exactly one shard; resources are kept by all of them
        names.every { n -> kept.count { it.contains("${n}.class".toString()) } == 1 }
        names.every { n -> kept.findIndexOf { it.contains("${n}.class".toString()) } == kept.findIndexOf { it.contains("${n}\$Inner.class".toString()) } }
        kept.every { it.contains("org/foo/resource.txt") }
        kept.every { it.size() > 50 }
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
