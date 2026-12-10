/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci

import org.elasticsearch.gradle.Version
import org.elasticsearch.gradle.fixtures.AbstractProjectBuilderPluginSpec
import org.elasticsearch.gradle.internal.BwcVersions
import org.elasticsearch.gradle.internal.info.BuildParameterExtension
import org.elasticsearch.gradle.internal.info.BuildParameterService
import org.elasticsearch.gradle.internal.util.ParamsUtils
import org.gradle.api.Project
import org.gradle.api.internal.TaskInternal
import org.gradle.api.plugins.JavaPlugin
import org.gradle.api.tasks.testing.Test
import org.gradle.language.base.plugins.LifecycleBasePlugin
import spock.lang.TempDir

class CiPartsPluginSpec extends AbstractProjectBuilderPluginSpec {

    static final CiPartSuite CHECK = new CiPartSuite("check", "checkPart", "check", ".ci/test-parts", true, false, "generateCiPartAssignment")
    static final CiPartSuite BC_UPGRADE = new CiPartSuite(
        "bcUpgradeTest",
        "bcUpgradeTestPart",
        "bcUpgradeTest",
        ".ci/test-parts/bc-upgrade",
        false,
        false,
        "generateBcUpgradeTestPartAssignment"
    )
    static final CiPartSuite ESQL_RELEASE = new CiPartSuite(
        "esqlReleaseTest",
        "releaseTestCheckEsqlPart",
        null,
        ".ci/test-parts/esql-release",
        false,
        false,
        "generateEsqlReleaseTestPartAssignment"
    )
    static final CiPartSuite BWC = new CiPartSuite("bwcTest", "bwcTestPart", "bwcTest", ".ci/test-parts/bwc", false, true, "generateBwcTestPartAssignment")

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
        new File(workspace, CHECK.assignmentFile()).text = new CiPartAssignment(3, [(":lib"): 2, (":qa"): 3]).toJson()
        new File(workspace, ".ci/test-parts/bc-upgrade").mkdirs()
        new File(workspace, BC_UPGRADE.assignmentFile()).text = new CiPartAssignment(2, [(":lib"): 1]).toJson()
        new File(workspace, ".ci/test-parts/esql-release").mkdirs()
        new File(workspace, ESQL_RELEASE.assignmentFile()).text = new CiPartAssignment(
            2,
            [(":lib"): 2],
            [(":lib"): ["releaseTestCheckRest", "releaseTestCheckGone"]]
        ).toJson()
        new File(workspace, ".ci/test-parts/bwc").mkdirs()
        new File(workspace, BWC.assignmentFile()).text = new CiPartAssignment(2, [(":lib"): 1]).toJson()
        rootProject = buildProject("elasticsearch", null, workspace)
        // what CiPartsSettingsPlugin registers from the ciParts block of settings.gradle
        CiPartSuitesService.register(rootProject.gradle, [CHECK, BC_UPGRADE, ESQL_RELEASE, BWC])
        project = buildProject("lib", rootProject)
        project.pluginManager.apply(JavaPlugin)
        project.tasks.register("internalClusterTest", Test)
        project.tasks.named("check") { dependsOn "internalClusterTest" }
    }

    def "registers one checkPart task per part"() {
        when:
        applyPlugin(project)

        then:
        (1..3).every { project.tasks.findByName("checkPart$it") != null }
        project.tasks.findByName("checkPart4") == null
    }

    def "only the home part depends on check"() {
        given:
        applyPlugin(project)

        expect:
        dependencies(1) == [] as Set
        dependencies(2) == [":lib:check"] as Set
        dependencies(3) == [] as Set
    }

    def "the home part also runs assemble when asked to"() {
        given:
        applyPlugin(project)
        project.extensions.getByType(CiPartsExtension).includeAssemble.set(true)

        expect:
        dependencies(2) == [":lib:check", ":lib:assemble"] as Set
        dependencies(1) == [] as Set
    }

    def "a release build's home part also runs assemble"() {
        given:
        registerBuildParams(false)
        applyPlugin(project)

        expect:
        dependencies(2).containsAll([":lib:check", ":lib:assemble"])
        dependencies(1).contains(":lib:assemble") == false
        dependencies(3).contains(":lib:assemble") == false
    }

    def "a snapshot build's home part runs check only"() {
        given:
        registerBuildParams(true)
        applyPlugin(project)

        expect:
        dependencies(2).contains(":lib:check")
        dependencies(2).contains(":lib:assemble") == false
    }

    def "a project missing from the assignment goes to the part its path hashes to"() {
        given:
        def other = buildProject("other", rootProject)
        applyPlugin(other)
        def assignment = CiPartAssignment.parse(new File(workspace, CHECK.assignmentFile()).text)
        int home = assignment.homePart(":other")

        expect:
        assignment.places(":other") == false
        (1..3).findAll { part -> dependencies(other, part).contains(":other:check") } == [home]
    }

    def "requested parts are read from part task names with or without a project path"() {
        expect:
        CiPartsPlugin.requestedParts(CHECK, ["checkPart1", ":server:checkPart10", "check", "checkPartX", "precheckPart2x", "bcUpgradeTestPart2"]) == [1, 10] as Set
        CiPartsPlugin.requestedParts(BC_UPGRADE, ["checkPart1", "bcUpgradeTestPart2"]) == [2] as Set
    }

    def "registers bcUpgradeTest part tasks from their own assignment"() {
        given:
        project.tasks.register("bcUpgradeTest", Test)
        applyPlugin(project)

        expect:
        project.tasks.findByName("bcUpgradeTestPart3") == null
        dependencies("bcUpgradeTestPart", 1) == [":lib:bcUpgradeTest"] as Set
        dependencies("bcUpgradeTestPart", 2) == [] as Set
    }

    def "the home part of a suite that does not assemble runs no assemble in a release build"() {
        given:
        project.tasks.register("bcUpgradeTest", Test)
        registerBuildParams(false)
        applyPlugin(project)

        expect:
        dependencies("bcUpgradeTestPart", 1) == [":lib:bcUpgradeTest"] as Set
        dependencies(2).contains(":lib:assemble")
    }

    def "the root project gets a generate task per suite"() {
        given:
        applyPlugin(rootProject)

        expect:
        with(rootProject.tasks.getByName("generateCiPartAssignment") as GenerateCiPartAssignmentTask) {
            configFile.get().asFile == new File(workspace, ".ci/test-parts/config.json").canonicalFile
            durationsFile.get().asFile == new File(workspace, ".ci/test-parts/durations.json").canonicalFile
            assignmentFile.get().asFile == new File(workspace, ".ci/test-parts/assignment.json").canonicalFile
            projectPaths.get() == [":", ":lib"] as Set
        }
        with(rootProject.tasks.getByName("generateBcUpgradeTestPartAssignment") as GenerateCiPartAssignmentTask) {
            assignmentFile.get().asFile == new File(workspace, ".ci/test-parts/bc-upgrade/assignment.json").canonicalFile
        }
        rootProject.tasks.findByName("checkPart1") != null
    }

    def "subprojects get no generate tasks"() {
        given:
        applyPlugin(project)

        expect:
        project.tasks.withType(GenerateCiPartAssignmentTask).isEmpty()
    }

    def "a project without lifecycle tasks gets no part tasks"() {
        given:
        def other = buildProject("other", rootProject)
        CiPartsSettingsPlugin.configureProject(other, [] as Set)

        expect:
        other.tasks.findByName("checkPart1") == null
    }

    def "registers no part tasks in a build without the suites service"() {
        given:
        def other = buildProject("other", null, new File(workspace, "other-build"))
        other.pluginManager.apply(CiPartsPlugin)

        expect:
        other.tasks.names.findAll { it.contains("Part") } == [] as Set
    }

    def "bcUpgradeTest part tasks of a project without bcUpgradeTest are empty"() {
        given:
        applyPlugin(project)

        expect:
        dependencies("bcUpgradeTestPart", 1) == [] as Set
        dependencies("bcUpgradeTestPart", 2) == [] as Set
    }

    def "a project outside the bcUpgradeTest assignment that has bcUpgradeTest still runs it in the part its path hashes to"() {
        given:
        def other = buildProject("other", rootProject)
        other.tasks.register("bcUpgradeTest", Test)
        applyPlugin(other)
        int home = homeOf(":other")

        expect:
        (1..2).findAll { dependencies(other, it, "bcUpgradeTestPart").contains(":other:bcUpgradeTest") } == [home]
    }

    def "a suite that lists its projects runs their listed tasks, leaving out ones that do not exist"() {
        given:
        project.tasks.register("releaseTestCheckRest") { dependsOn "internalClusterTest" }
        def other = buildProject("other", rootProject)
        applyPlugin(project)
        applyPlugin(other)

        expect:
        dependencies("releaseTestCheckEsqlPart", 2) == [":lib:releaseTestCheckRest"] as Set
        dependencies("releaseTestCheckEsqlPart", 1) == [] as Set
        // projects outside the suite run nothing in it
        (1..2).every { dependencies(other, it, "releaseTestCheckEsqlPart").isEmpty() }
    }

    def "BWC part tasks are created per version on request"() {
        given:
        registerBwcTasks("9.1.0")
        applyPlugin(project)

        expect:
        dependencies("v9.1.0#bwcTestPart", 1) == [":lib:v9.1.0#bwcTest"] as Set
        dependencies("v9.1.0#bwcTestPart", 2) == [] as Set
        project.tasks.findByName("v9.1.0#bwcTestPart3") == null
        // a version this project has no BWC tasks for
        dependencies("v9.2.0#bwcTestPart1", 0) == [] as Set
        dependencies("v9.2.0#bwcTestPart2", 0) == [] as Set
    }

    def "a BWC part task of a version the build does not know fails the build"() {
        given:
        registerBwcTasks("9.1.0")
        registerBuildParams(true, bwcVersions("8.18.0", "8.19.0", "9.0.0", "9.1.0", "9.2.0"))
        applyPlugin(project)

        when:
        project.tasks.getByName("v1.2.3#bwcTestPart1")

        then:
        def e = thrown(Exception)
        rootCause(e).message ==
            "Cannot run [v1.2.3#bwcTestPart1]: [1.2.3] is not a BWC version of this build, which has [8.18.0, 8.19.0, 9.0.0, 9.1.0, 9.2.0]"
    }

    def "a BWC part task of a version the build knows works with or without BWC tasks for it"() {
        given:
        registerBwcTasks("9.1.0")
        registerBuildParams(true, bwcVersions("8.18.0", "8.19.0", "9.0.0", "9.1.0", "9.2.0"))
        applyPlugin(project)

        expect:
        dependencies("v9.1.0#bwcTestPart", 1) == [":lib:v9.1.0#bwcTest"] as Set
        dependencies("v9.1.0#bwcTestPart", 2) == [] as Set
        dependencies("v9.2.0#bwcTestPart1", 0) == [] as Set
        // a part out of range is still no task, whatever the version
        project.tasks.findByName("v1.2.3#bwcTestPart3") == null
    }

    def "a project outside the BWC assignment that has bwcTest runs it in the part its path hashes to only"() {
        given:
        def other = buildProject("other", rootProject)
        other.tasks.register("v9.1.0#bwcTest", Test)
        applyPlugin(other)
        def assignment = CiPartAssignment.parse(new File(workspace, BWC.assignmentFile()).text)
        int home = assignment.homePart(":other")

        expect:
        assignment.places(":other") == false
        (1..2).findAll { dependencies(other, it, "v9.1.0#bwcTestPart").contains(":other:v9.1.0#bwcTest") } == [home]
        (1..2).collectMany { dependencies(other, it, "v9.1.0#bwcTestPart") as List } == [":other:v9.1.0#bwcTest"]
    }

    def "requested BWC parts are read for any version"() {
        expect:
        CiPartsPlugin.requestedParts(BWC, ["v9.1.0#bwcTestPart2", ":qa:v8.19.10#bwcTestPart1", "v9.1#bwcTestPart3", "checkPart1"]) ==
            [1, 2] as Set
        CiPartsPlugin.requestedParts(CHECK, ["checkPart1", "v9.1.0#bwcTestPart2"]) == [1] as Set
    }

    def "without a fork budget, test tasks that start clusters share one throttle by count"() {
        given:
        project.gradle.startParameter.taskNames = ["checkPart1"]
        project.tasks.register("yamlRestTest", Test)
        project.tasks.register("test2", Test)

        when:
        applyPlugin(project)

        then:
        services("yamlRestTest") == [CiHeavyTestThrottle.FLAT_NAME] as Set
        services("internalClusterTest") == [CiHeavyTestThrottle.FLAT_NAME] as Set
        services("test2").isEmpty()
    }

    def "with a fork budget, a test task that starts clusters uses one layer per fork the assignment gives it"() {
        given:
        writeAssignmentWithForkBudget()
        project.tasks.register("yamlRestTest", Test)
        project.gradle.startParameter.taskNames = ["checkPart1"]

        when:
        applyPlugin(project)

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
        project.tasks.register("yamlRestTest", Test)
        System.setProperty(CiHeavyTestThrottle.MAX_PARALLEL_PROPERTY, "3")
        project.gradle.startParameter.taskNames = ["checkPart1"]

        when:
        applyPlugin(project)

        then:
        services("yamlRestTest") == [CiHeavyTestThrottle.FLAT_NAME] as Set
        project.gradle.sharedServices.registrations.getByName(CiHeavyTestThrottle.FLAT_NAME).maxParallelUsages.get() == 3

        cleanup:
        System.clearProperty(CiHeavyTestThrottle.MAX_PARALLEL_PROPERTY)
    }

    def "test tasks are not throttled when no part task is requested"() {
        given:
        writeAssignmentWithForkBudget()
        project.tasks.register("yamlRestTest", Test)

        when:
        applyPlugin(project)

        then:
        services("yamlRestTest").isEmpty()
    }

    def "part tasks of two suites cannot be requested in one build"() {
        given:
        project.gradle.startParameter.taskNames = ["checkPart1", "bcUpgradeTestPart1"]

        when:
        applyPlugin(project)

        then:
        def e = thrown(Exception)
        (e instanceof IllegalArgumentException ? e : e.cause).message.contains("cannot run in one build")
    }

    /** Applies the plugin as {@link CiPartsSettingsPlugin} does: by id, once the project has lifecycle tasks. */
    private static void applyPlugin(Project p) {
        CiPartsSettingsPlugin.configureProject(p, [":", ":lib"] as Set)
        p.pluginManager.apply(LifecycleBasePlugin)
    }

    private void writeAssignmentWithForkBudget() {
        new File(workspace, CHECK.assignmentFile()).text = new CiPartAssignment(
            3,
            [(":lib"): 1],
            [:],
            [(":lib:yamlRestTest"): 3],
            [4, 2, 1]
        ).toJson()
    }

    private Set<String> services(String taskName) {
        def task = project.tasks.getByName(taskName) as TaskInternal
        return task.requiredServices.elements.collect { it.name } as Set
    }

    private void registerBwcTasks(String version) {
        def yaml = project.tasks.register("v${version}#yamlBwcTest", Test)
        project.tasks.register("v${version}#bwcTest", Test) { dependsOn yaml }
    }

    private int homeOf(String projectPath) {
        return CiPartAssignment.parse(new File(workspace, BC_UPGRADE.assignmentFile()).text).homePart(projectPath)
    }

    /** Registers the build parameters service that elasticsearch.global-build-info registers in real builds. */
    private void registerBuildParams(boolean snapshotBuild, BwcVersions bwcVersions = null) {
        BuildParameterExtension params = Stub(BuildParameterExtension) {
            getSnapshotBuild() >> snapshotBuild
            getBwcVersions() >> bwcVersions
        }
        project.gradle.sharedServices.registerIfAbsent(ParamsUtils.BUILD_PARAMS_SERVICE_NAME, BuildParameterService) { spec ->
            spec.parameters.buildParams.set(params)
        }
    }

    /** The BWC versions of a build whose current version is the last of {@code versions}. */
    private static BwcVersions bwcVersions(String... versions) {
        List<Version> all = versions.collect { Version.fromString(it) }
        return new BwcVersions(all.last(), all, [])
    }

    private static Throwable rootCause(Throwable e) {
        return e.cause == null ? e : rootCause(e.cause)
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
