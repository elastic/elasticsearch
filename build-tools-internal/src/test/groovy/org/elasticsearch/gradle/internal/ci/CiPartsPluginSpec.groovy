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
        new File(workspace, ".ci/test-parts/bc-upgrade").mkdirs()
        new File(workspace, CiPartsPlugin.BC_UPGRADE_ASSIGNMENT_FILE).text = new CiPartAssignment(
            2,
            [(":lib:bcUpgradeTest"): new CiPartAssignment.Split(3, CiPartAssignment.SplitBy.CLASS)],
            [(":lib:bcUpgradeTest#0"): 1, (":lib:bcUpgradeTest#1"): 2, (":lib:bcUpgradeTest#2"): 2],
            [(":lib"): 2]
        ).toJson()
        new File(workspace, ".ci/test-parts/esql-release").mkdirs()
        new File(workspace, CiPartsPlugin.ESQL_RELEASE_ASSIGNMENT_FILE).text = new CiPartAssignment(
            2,
            [:],
            [(":lib:internalClusterTest"): 2],
            [(":lib"): 1]
        ).toJson()
        new File(workspace, ".ci/test-parts/bwc").mkdirs()
        new File(workspace, CiPartsPlugin.BWC_ASSIGNMENT_FILE).text = new CiPartAssignment(
            3,
            [(":lib:v{V}#bwcTest"): new CiPartAssignment.Split(2, CiPartAssignment.SplitBy.CLASS)],
            [(":lib:v{V}#bwcTest#0"): 1, (":lib:v{V}#bwcTest#1"): 2, (":lib:v{V}#yamlBwcTest"): 3],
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

    def "work that depends on a test task runs with that test, not in the home part"() {
        given:
        def report = project.tasks.register("testReport") {
            dependsOn "internalClusterTest"
            doLast {}
        }
        project.tasks.named("check") { dependsOn report }
        applyPluginUnderTest(project)

        expect:
        // :lib's home is part 3, but internalClusterTest runs in part 2
        names(2).contains(":lib:testReport")
        names(3).contains(":lib:testReport") == false
        names(1).contains(":lib:testReport") == false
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

    def "the other test tasks of a requested part should run after its run-first tasks, longest first"() {
        given:
        new File(workspace, CiPartsPlugin.ASSIGNMENT_FILE).text = new CiPartAssignment(
            3,
            [(":lib:yamlRestTest"): new CiPartAssignment.Split(2, CiPartAssignment.SplitBy.YAML_FILE)],
            [(":lib:test"): 1, (":lib:internalClusterTest"): 2, (":lib:yamlRestTest#0"): 2, (":lib:yamlRestTest#1"): 3,
             (":other:longTest"): 2],
            [(":lib"): 3, (":other"): 1],
            // :gone:test no longer exists and is skipped; :other:longTest is another project's and is ordered by its path
            [":lib:yamlRestTest", ":gone:test", ":other:longTest", ":lib:internalClusterTest"]
        ).toJson()
        project.gradle.startParameter.taskNames = ["checkPart2", "checkPart3"]
        // check can reach tasks of other projects (or, for the root project, of included builds that already ran)
        def other = buildProject("other", rootProject)
        def otherThing = other.tasks.register("otherThing") { doLast {} }
        project.tasks.named("check") { dependsOn otherThing }
        applyPluginUnderTest(project)
        other.pluginManager.apply(CiPartsPlugin)
        // registered after the plugin is applied, as build scripts register test tasks after ci-parts arrives
        other.tasks.register("longTest", Test)
        // each project records which of its own run-first tasks exist once every project is evaluated
        projectsEvaluated()
        // building the graph resolves the part tasks' dependencies, which adds the ordering
        names(2)
        names(3)
        names(1)

        expect:
        // only the ordering this plugin adds; the java plugin has test tasks run after jar
        added("yamlRestTest") == [] as Set
        added("internalClusterTest") == [":lib:yamlRestTest", ":other:longTest"] as Set
        // projects share only the paths of their run-first tasks that exist, never their task models (isolated projects)
        service().runFirstTasks() == [":lib:yamlRestTest", ":lib:internalClusterTest", ":other:longTest"] as Set
        // non-test work is not ordered: it includes build steps (compileJava, processResources, ...) that run-first
        // tests of other projects depend on, and ordering those after the tests broke Gradle's task graph calculation
        added("precommitThing") == [] as Set
        // part 1 was not requested, so its tasks are not reordered
        added("test") == [] as Set
        // the other project's task is left to that project
        names(3).contains(":other:otherThing")
        otherThing.get().shouldRunAfter.getDependencies(otherThing.get()).isEmpty()
    }

    def "parts are not reordered unless part tasks are requested"() {
        given:
        new File(workspace, CiPartsPlugin.ASSIGNMENT_FILE).text = new CiPartAssignment(3, [:], [(":lib:test"): 1], [(":lib"): 1], [":lib:test"]).toJson()
        project.gradle.startParameter.taskNames = ["check"]
        applyPluginUnderTest(project)
        names(1)

        expect:
        added("precommitThing") == [] as Set
    }

    def "cluster tests are throttled when part tasks are requested"() {
        given:
        project.gradle.startParameter.taskNames = taskNames
        project.gradle.startParameter.maxWorkerCount = 16
        if (override != null) {
            System.setProperty(CiHeavyTestThrottle.MAX_PARALLEL_PROPERTY, override)
        }

        when:
        applyPluginUnderTest(project)
        def registration = project.gradle.sharedServices.registrations.findByName("ciHeavyTestThrottle")

        then:
        (registration?.maxParallelUsages?.get()) == expectedLimit
        usesThrottle("internalClusterTest") == (expectedLimit != null)
        usesThrottle("yamlRestTest") == (expectedLimit != null)
        // unit tests are never throttled
        usesThrottle("test") == false

        cleanup:
        System.clearProperty(CiHeavyTestThrottle.MAX_PARALLEL_PROPERTY)

        where:
        taskNames              | override || expectedLimit
        ["checkPart2"]         | null     || 8
        ["bcUpgradeTestPart1"] | null     || 8
        ["v9.1.0#bwcTestPart1"] | null    || 8
        ["checkPart2"]         | "3"      || 3
        ["checkPart2"]         | "0"      || null
        ["check"]              | null     || null
    }

    def "requested parts are read from checkPart task requests"() {
        expect:
        CiPartsPlugin.requestedParts(CiPartsPlugin.CHECK, ["checkPart3", ":server:checkPart12", "check", "checkPart", "checkPart2x", "bcUpgradeTestPart1"]) == [3, 12] as Set
        CiPartsPlugin.requestedParts(CiPartsPlugin.BC_UPGRADE, ["checkPart3", "bcUpgradeTestPart1", ":qa:rolling-upgrade:bcUpgradeTestPart2"]) == [1, 2] as Set
    }

    def "requested BWC parts are read by version"() {
        expect:
        CiPartsPlugin.requestedPartsByVersion(
            CiPartsPlugin.BWC,
            ["v9.1.0#bwcTestPart2", ":qa:rolling-upgrade:v8.19.3#bwcTestPart5", "v9.1.0#bwcTestPart3", "checkPart3", "bwcTestPart1", "v9.1#bwcTestPart1"]
        ) == ["8.19.3": [5] as Set, "9.1.0": [2, 3] as Set]
        CiPartsPlugin.requestedParts(CiPartsPlugin.BWC, ["v9.1.0#bwcTestPart2", ":x:v8.19.3#bwcTestPart5"]) == [2, 5] as Set
        // the other suites don't take BWC part requests for their own
        CiPartsPlugin.requestedParts(CiPartsPlugin.CHECK, ["v9.1.0#bwcTestPart2"]).isEmpty()
        CiPartsPlugin.requestedPartsByVersion(CiPartsPlugin.CHECK, ["checkPart3"]) == ["": [3] as Set]
    }

    def "BWC parts are created on request for any version and split v<version>#bwcTest"() {
        given:
        registerBwcTasks("9.1.0")
        applyPluginUnderTest(project)

        expect:
        bwcNames("9.1.0", 1) == [":lib:v9.1.0#bwcTest"] as Set
        bwcNames("9.1.0", 2) == [":lib:v9.1.0#bwcTest"] as Set
        // the test task bwcTest depends on is placed on its own
        bwcNames("9.1.0", 3) == [":lib:v9.1.0#yamlBwcTest"] as Set
        project.tasks.findByName("v9.1.0#bwcTestPart4") == null
        // a version the project has no tests for gets empty parts
        bwcNames("8.19.3", 1) == [] as Set
        // the union of all parts is what v<version>#bwcTest runs
        (1..3).collect { bwcNames("9.1.0", it) }.sum() == [":lib:v9.1.0#bwcTest", ":lib:v9.1.0#yamlBwcTest"] as Set
    }

    def "a requested BWC part runs only its shards and skips the chained test tasks it doesn't hold"() {
        given:
        registerBwcTasks("9.1.0")
        registerBwcTasks("8.19.3")
        project.gradle.startParameter.taskNames = ["v9.1.0#bwcTestPart2"]
        applyPluginUnderTest(project)
        bwcNames("9.1.0", 2)

        expect:
        project.tasks.getByName("v9.1.0#bwcTest").inputs.properties["ciShards"] == "CLASS=2:1"
        // yamlBwcTest runs in part 3; Gradle still schedules it here as a dependency of bwcTest, where it is skipped
        project.tasks.getByName("v9.1.0#yamlBwcTest").onlyIf.isSatisfiedBy(project.tasks.getByName("v9.1.0#yamlBwcTest")) == false
        // other versions' tasks are untouched
        project.tasks.getByName("v8.19.3#bwcTest").inputs.properties["ciShards"] == null
        project.tasks.getByName("v8.19.3#yamlBwcTest").onlyIf.isSatisfiedBy(project.tasks.getByName("v8.19.3#yamlBwcTest"))
    }

    def "a chained test task runs in the BWC part that holds it"() {
        given:
        registerBwcTasks("9.1.0")
        project.gradle.startParameter.taskNames = ["v9.1.0#bwcTestPart3"]
        applyPluginUnderTest(project)
        bwcNames("9.1.0", 3)
        def yaml = project.tasks.getByName("v9.1.0#yamlBwcTest")

        expect:
        yaml.onlyIf.isSatisfiedBy(yaml)
        project.tasks.getByName("v9.1.0#bwcTest").inputs.properties["ciShards"] == null
    }

    def "a chained test task is not ordered after the run-first task that depends on it"() {
        given:
        new File(workspace, CiPartsPlugin.BWC_ASSIGNMENT_FILE).text = new CiPartAssignment(
            3,
            [(":lib:v{V}#bwcTest"): new CiPartAssignment.Split(2, CiPartAssignment.SplitBy.CLASS)],
            [(":lib:v{V}#bwcTest#0"): 1, (":lib:v{V}#bwcTest#1"): 2, (":lib:v{V}#yamlBwcTest"): 2],
            [(":lib"): 3],
            runFirst
        ).toJson()
        registerBwcTasks("9.1.0")
        project.gradle.startParameter.taskNames = ["v9.1.0#bwcTestPart2"]
        applyPluginUnderTest(project)
        projectsEvaluated()
        bwcNames("9.1.0", 2)
        def bwcService = project.gradle.sharedServices.registrations.getByName("ciParts-bwcTestPart").service.get() as CiPartsBuildService

        expect:
        // the run-first keys are recorded as the requested version's task paths, so the ordering below has something to skip
        bwcService.runFirstTasks() == runFirst.collect { it.replace("{V}", "9.1.0") } as Set
        // bwcTest depends on yamlBwcTest, so ordering yamlBwcTest after it would contradict that dependency
        added("v9.1.0#yamlBwcTest") == [] as Set

        where:
        // yamlBwcTest not run-first, or run-first but shorter than bwcTest
        runFirst << [[":lib:v{V}#bwcTest"], [":lib:v{V}#bwcTest", ":lib:v{V}#yamlBwcTest"]]
    }

    def "bcUpgradeTest parts split the bcUpgradeTest task by class"() {
        given:
        project.gradle.startParameter.taskNames = ["bcUpgradeTestPart2"]
        project.tasks.register("bcUpgradeTest", Test)
        applyPluginUnderTest(project)

        expect:
        bcNames(1) == [":lib:bcUpgradeTest"] as Set
        bcNames(2) == [":lib:bcUpgradeTest"] as Set
        // only bcUpgradeTest is in these parts, not check's work
        project.tasks.getByName("bcUpgradeTest").inputs.properties["ciShards"] == "CLASS=3:1,2"
        // the check suite's split task is untouched by bcUpgradeTestPartN requests
        project.tasks.getByName("yamlRestTest").systemProperties["tests.rest.shard"] == null
    }

    def "ES|QL release parts split esqlReleaseTestCheck and never assemble"() {
        given:
        // like the single-node QA project, the release suite can cover just part of a project's check
        project.tasks.register("esqlReleaseTestCheck") { dependsOn "internalClusterTest", "precommitThing" }
        applyPluginUnderTest(project)
        project.extensions.getByType(CiPartsExtension).includeAssemble.set(true)

        expect:
        releaseNames(1) == [":lib:precommitThing"] as Set
        releaseNames(2) == [":lib:internalClusterTest"] as Set
    }

    def "projects without esqlReleaseTestCheck get empty ES|QL release parts"() {
        given:
        applyPluginUnderTest(project)
        project.extensions.getByType(CiPartsExtension).includeAssemble.set(true)

        expect:
        releaseNames(1) == [] as Set
        releaseNames(2) == [] as Set
    }

    def "projects without bcUpgradeTest get empty bcUpgradeTest parts but for assemble"() {
        given:
        applyPluginUnderTest(project)
        project.extensions.getByType(CiPartsExtension).includeAssemble.set(true)

        expect:
        bcNames(1) == [] as Set
        // :lib's home part in the bcUpgradeTest assignment
        bcNames(2) == [":lib:assemble"] as Set
    }

    def "a bcUpgradeTest task missing from the assignment runs whole in exactly one part"() {
        given:
        def other = buildProject("other", rootProject)
        other.tasks.register("bcUpgradeTest", Test)
        other.gradle.startParameter.taskNames = ["bcUpgradeTestPart1"]
        applyPluginUnderTest(other)
        def deps = { int part ->
            def task = other.tasks.getByName("bcUpgradeTestPart$part")
            task.taskDependencies.getDependencies(task).collect { it.path } as Set
        }

        expect:
        [deps(1), deps(2)].count { it == [":other:bcUpgradeTest"] as Set } == 1
        [deps(1), deps(2)].count { it.isEmpty() } == 1
        other.tasks.getByName("bcUpgradeTest").inputs.properties["ciShards"] == null
    }

    def "split yaml tasks only run the shards of the requested parts"() {
        given:
        project.gradle.startParameter.taskNames = ["checkPart2"]
        applyPluginUnderTest(project)

        expect:
        project.tasks.getByName("yamlRestTest").systemProperties["tests.rest.shard"] == "2:0"
        project.tasks.getByName("yamlRestTest").inputs.properties["ciShards"] == "YAML_FILE=2:0"
        // unsplit tasks are untouched
        project.tasks.getByName("internalClusterTest").systemProperties["tests.rest.shard"] == null
    }

    def "split tasks run whole when every shard or no shard is requested"() {
        given:
        project.gradle.startParameter.taskNames = taskNames
        applyPluginUnderTest(project)

        expect:
        project.tasks.getByName("yamlRestTest").systemProperties["tests.rest.shard"] == null

        where:
        taskNames << [["checkPart2", "checkPart3"], ["checkPart1"], ["check"]]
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

    /** Like rolling upgrade: bwcTest is a test task that depends on another one. */
    private void registerBwcTasks(String version) {
        def yaml = project.tasks.register("v${version}#yamlBwcTest", Test)
        project.tasks.register("v${version}#bwcTest", Test) { dependsOn yaml }
    }

    private Set<String> bwcNames(String version, int part) {
        def task = project.tasks.getByName("v${version}#bwcTestPart${part}")
        return task.taskDependencies.getDependencies(task).collect { it.path } as Set
    }

    private boolean usesThrottle(String taskName) {
        def task = project.tasks.getByName(taskName)
        return task.requiredServices.elements.any { it.get() instanceof CiHeavyTestThrottle }
    }

    /** The tasks {@code taskName} should run after, other than its project's jar task. */
    private Set<String> added(String taskName) {
        def task = project.tasks.getByName(taskName)
        return (task.shouldRunAfter.getDependencies(task).collect { it.path } as Set) - ":lib:jar"
    }

    private Set<String> releaseNames(int part) {
        def task = project.tasks.getByName("releaseTestCheckEsqlPart$part")
        return task.taskDependencies.getDependencies(task).collect { it.path } as Set
    }

    private Set<String> bcNames(int part) {
        def task = project.tasks.getByName("bcUpgradeTestPart$part")
        return task.taskDependencies.getDependencies(task).collect { it.path } as Set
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

    /** Fires Gradle's projectsEvaluated event, which ProjectBuilder does not. */
    private void projectsEvaluated() {
        (project.gradle as org.gradle.api.internal.GradleInternal).buildListenerBroadcaster.projectsEvaluated(project.gradle)
    }

    private CiPartsBuildService service() {
        return project.gradle.sharedServices.registrations.getByName("ciParts-checkPart").service.get() as CiPartsBuildService
    }

    private Set<String> names(int part) {
        def task = project.tasks.getByName("checkPart$part")
        return task.taskDependencies.getDependencies(task).collect { it.path } as Set
    }
}
