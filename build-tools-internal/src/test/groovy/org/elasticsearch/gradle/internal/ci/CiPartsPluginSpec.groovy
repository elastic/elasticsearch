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
        new File(workspace, ".ci/test-parts/bc-upgrade").mkdirs()
        new File(workspace, CiPartsPlugin.BC_UPGRADE_ASSIGNMENT_FILE).text = new CiPartAssignment(
            2,
            [(":lib"): 1],
            [(":lib:bcUpgradeTest"): new Split(2, SplitBy.CLASS)],
            [(":lib:bcUpgradeTest#0"): 1, (":lib:bcUpgradeTest#1"): 2]
        ).toJson()
        new File(workspace, ".ci/test-parts/esql-release").mkdirs()
        new File(workspace, CiPartsPlugin.ESQL_RELEASE_ASSIGNMENT_FILE).text = new CiPartAssignment(
            2,
            [(":lib"): 2],
            [:],
            [:],
            [(":lib"): ["releaseTestCheckRest", "releaseTestCheckGone"]]
        ).toJson()
        new File(workspace, ".ci/test-parts/bwc").mkdirs()
        new File(workspace, CiPartsPlugin.BWC_ASSIGNMENT_FILE).text = new CiPartAssignment(
            2,
            [(":lib"): 1],
            [(":lib:v{V}#bwcTest"): new Split(2, SplitBy.CLASS)],
            [(":lib:v{V}#bwcTest#0"): 1, (":lib:v{V}#bwcTest#1"): 2]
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
        CiPartsPlugin.requestedParts(CiPartsPlugin.CHECK, ["checkPart1", ":server:checkPart10", "check", "checkPartX", "precheckPart2x", "bcUpgradeTestPart2"]) == [1, 10] as Set
        CiPartsPlugin.requestedParts(CiPartsPlugin.BC_UPGRADE, ["checkPart1", "bcUpgradeTestPart2"]) == [2] as Set
    }

    def "registers bcUpgradeTest part tasks from their own assignment"() {
        given:
        project.tasks.register("bcUpgradeTest", Test)
        applyPluginUnderTest(project)
        project.extensions.getByType(CiPartsExtension).includeAssemble.set(true)

        expect:
        project.tasks.findByName("bcUpgradeTestPart3") == null
        dependencies("bcUpgradeTestPart", 1) == [":lib:bcUpgradeTest", ":lib:assemble"] as Set
        dependencies("bcUpgradeTestPart", 2) == [":lib:bcUpgradeTest"] as Set
    }

    def "bcUpgradeTest part tasks of a project without bcUpgradeTest are empty"() {
        given:
        applyPluginUnderTest(project)

        expect:
        dependencies("bcUpgradeTestPart", 1) == [] as Set
        dependencies("bcUpgradeTestPart", 2) == [] as Set
    }

    def "requested bcUpgradeTest parts narrow its split by the bcUpgradeTest assignment"() {
        given:
        project.tasks.register("bcUpgradeTest", Test)
        project.gradle.startParameter.taskNames = ["bcUpgradeTestPart2"]
        applyPluginUnderTest(project)

        expect:
        project.tasks.getByName("bcUpgradeTest").inputs.properties["ciShards"] == "CLASS=2:1"
        // the check assignment does not apply: the project's bcUpgradeTest home part is 1
        runs(project.tasks.getByName("test")) == false
        runs(project.tasks.getByName("yamlRestTest")) == false
    }

    def "projects outside the bcUpgradeTest suite keep their test tasks when bcUpgradeTest parts are requested"() {
        given:
        // :other is not in the bcUpgradeTest assignment; a test task of it that a project in the suite needs must run
        def other = buildProject("other", rootProject)
        other.tasks.register("javaRestTest", Test)
        other.gradle.startParameter.taskNames = ["bcUpgradeTestPart1", "bcUpgradeTestPart2"].findAll { it != "bcUpgradeTestPart${homeOf(':other')}" }
        applyPluginUnderTest(other)

        expect:
        runs(other.tasks.getByName("javaRestTest"))
    }

    def "a project outside the bcUpgradeTest assignment that has bcUpgradeTest still runs it in the part its path hashes to"() {
        given:
        def other = buildProject("other", rootProject)
        other.tasks.register("bcUpgradeTest", Test)
        applyPluginUnderTest(other)
        int home = homeOf(":other")

        expect:
        (1..2).findAll { dependencies(other, it, "bcUpgradeTestPart").contains(":other:bcUpgradeTest") } == [home]
    }

    def "a suite that lists its projects runs their listed tasks, leaving out ones that do not exist"() {
        given:
        project.tasks.register("releaseTestCheckRest") { dependsOn "yamlRestTest" }
        def other = buildProject("other", rootProject)
        applyPluginUnderTest(project)
        applyPluginUnderTest(other)

        expect:
        dependencies("releaseTestCheckEsqlPart", 2) == [":lib:releaseTestCheckRest"] as Set
        dependencies("releaseTestCheckEsqlPart", 1) == [] as Set
        // projects outside the suite run nothing in it
        (1..2).every { dependencies(other, it, "releaseTestCheckEsqlPart").isEmpty() }
    }

    def "projects outside a suite that lists its projects keep their test tasks when its parts are requested"() {
        given:
        // e.g. a test task of :other that a listed project's release checks depend on
        def other = buildProject("other", rootProject)
        other.tasks.register("javaRestTest", Test)
        other.gradle.startParameter.taskNames = ["releaseTestCheckEsqlPart1", "releaseTestCheckEsqlPart2"]
        applyPluginUnderTest(other)

        expect:
        runs(other.tasks.getByName("javaRestTest"))
    }

    def "BWC part tasks are created per version on request"() {
        given:
        registerBwcTasks("9.1.0")
        applyPluginUnderTest(project)

        expect:
        dependencies("v9.1.0#bwcTestPart", 1) == [":lib:v9.1.0#bwcTest"] as Set
        dependencies("v9.1.0#bwcTestPart", 2) == [":lib:v9.1.0#bwcTest"] as Set
        project.tasks.findByName("v9.1.0#bwcTestPart3") == null
        // a version this project has no BWC tasks for
        dependencies("v9.2.0#bwcTestPart1", 0) == [] as Set
        dependencies("v9.2.0#bwcTestPart2", 0) == [] as Set
    }

    def "requested BWC parts narrow split BWC tasks and keep chained ones in the home part"() {
        given:
        registerBwcTasks("9.1.0")
        project.gradle.startParameter.taskNames = ["v9.1.0#bwcTestPart2"]
        applyPluginUnderTest(project)
        def bwcTest = project.tasks.getByName("v9.1.0#bwcTest")

        expect:
        bwcTest.inputs.properties["ciShards"] == "CLASS=2:1"
        runs(bwcTest)
        // bwcTest depends on yamlBwcTest, which runs only in the project's home part, part 1
        runs(project.tasks.getByName("v9.1.0#yamlBwcTest")) == false
    }

    def "the home BWC part runs its shard and the chained test tasks"() {
        given:
        registerBwcTasks("9.1.0")
        project.gradle.startParameter.taskNames = [":lib:v9.1.0#bwcTestPart1"]
        applyPluginUnderTest(project)

        expect:
        project.tasks.getByName("v9.1.0#bwcTest").inputs.properties["ciShards"] == "CLASS=2:0"
        runs(project.tasks.getByName("v9.1.0#yamlBwcTest"))
    }

    def "requested BWC parts are read by version"() {
        expect:
        CiPartsPlugin.requestedPartsByVersion(CiPartsPlugin.BWC, ["v9.1.0#bwcTestPart2", ":qa:v8.19.10#bwcTestPart1", "v9.1#bwcTestPart3", "checkPart1"]) ==
            ["9.1.0": [2] as Set, "8.19.10": [1] as Set]
        CiPartsPlugin.requestedPartsByVersion(CiPartsPlugin.CHECK, ["checkPart1", "v9.1.0#bwcTestPart2"]) == ["": [1] as Set]
    }

    def "projects outside the BWC assignment keep their test tasks when BWC parts are requested"() {
        given:
        def other = buildProject("other", rootProject)
        other.tasks.register("javaRestTest", Test)
        other.gradle.startParameter.taskNames = ["v9.1.0#bwcTestPart1", "v9.1.0#bwcTestPart2"]
        applyPluginUnderTest(other)

        expect:
        runs(other.tasks.getByName("javaRestTest"))
    }

    def "without a fork budget, test tasks that start clusters share one throttle by count"() {
        given:
        project.gradle.startParameter.taskNames = ["checkPart1"]
        project.tasks.register("test2", Test)

        when:
        applyPluginUnderTest(project)

        then:
        services("yamlRestTest") == [CiHeavyTestThrottle.FLAT_NAME] as Set
        services("internalClusterTest") == [CiHeavyTestThrottle.FLAT_NAME] as Set
        services("test2").isEmpty()
    }

    def "with a fork budget, a test task that starts clusters uses one layer per fork the assignment gives it"() {
        given:
        writeAssignmentWithForkBudget()
        project.gradle.startParameter.taskNames = ["checkPart1"]

        when:
        applyPluginUnderTest(project)

        then:
        services("yamlRestTest") == [CiHeavyTestThrottle.layerName(1), CiHeavyTestThrottle.layerName(2), CiHeavyTestThrottle.layerName(3)] as Set
        // not in the assignment's forks: the least weight
        services("internalClusterTest") == [CiHeavyTestThrottle.layerName(1)] as Set
        project.gradle.sharedServices.registrations.getByName(CiHeavyTestThrottle.layerName(1)).maxParallelUsages.get() == 4
        project.gradle.sharedServices.registrations.getByName(CiHeavyTestThrottle.layerName(3)).maxParallelUsages.get() == 1
    }

    def "a positive override limits test tasks that start clusters by count, even with a fork budget"() {
        given:
        writeAssignmentWithForkBudget()
        System.setProperty(CiHeavyTestThrottle.MAX_PARALLEL_PROPERTY, "3")
        project.gradle.startParameter.taskNames = ["checkPart1"]

        when:
        applyPluginUnderTest(project)

        then:
        services("yamlRestTest") == [CiHeavyTestThrottle.FLAT_NAME] as Set
        project.gradle.sharedServices.registrations.getByName(CiHeavyTestThrottle.FLAT_NAME).maxParallelUsages.get() == 3

        cleanup:
        System.clearProperty(CiHeavyTestThrottle.MAX_PARALLEL_PROPERTY)
    }

    def "test tasks are not throttled when no part task is requested"() {
        given:
        writeAssignmentWithForkBudget()

        when:
        applyPluginUnderTest(project)

        then:
        services("yamlRestTest").isEmpty()
    }

    def "part tasks of two suites cannot be requested in one build"() {
        given:
        project.gradle.startParameter.taskNames = ["checkPart1", "bcUpgradeTestPart1"]

        when:
        applyPluginUnderTest(project)

        then:
        def e = thrown(Exception)
        (e instanceof IllegalArgumentException ? e : e.cause).message.contains("cannot run in one build")
    }

    private void writeAssignmentWithForkBudget() {
        new File(workspace, CiPartsPlugin.ASSIGNMENT_FILE).text = new CiPartAssignment(
            3,
            [(":lib"): 1],
            [:],
            [:],
            [:],
            [(":lib:yamlRestTest"): 3],
            [4, 2, 1]
        ).toJson()
    }

    private Set<String> services(String taskName) {
        def task = project.tasks.getByName(taskName) as TaskInternal
        return task.requiredServices.elements.collect { it.name } as Set
    }

    private int homeOf(String projectPath) {
        return CiPartAssignment.parse(new File(workspace, CiPartsPlugin.BC_UPGRADE_ASSIGNMENT_FILE).text).homePart(projectPath)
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

    private void registerBwcTasks(String version) {
        def yaml = project.tasks.register("v${version}#yamlBwcTest", Test)
        project.tasks.register("v${version}#bwcTest", Test) { dependsOn yaml }
    }

    private static boolean runs(task) {
        return (task as TaskInternal).onlyIf.isSatisfiedBy(task as TaskInternal)
    }

    private Set<String> dependencies(int part) {
        return dependencies(project, part)
    }

    private Set<String> dependencies(String prefix, int part) {
        return dependencies(project, part, prefix)
    }

    private static Set<String> dependencies(Project p, int part, String prefix = "checkPart") {
        def task = p.tasks.getByName(part == 0 ? prefix : "$prefix$part")
        return task.taskDependencies.getDependencies(task).collect { it.path } as Set
    }
}
