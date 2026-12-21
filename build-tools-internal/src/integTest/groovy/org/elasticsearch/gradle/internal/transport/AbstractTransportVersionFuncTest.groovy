/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.transport

import org.elasticsearch.gradle.fixtures.AbstractGradleFuncTest
import org.gradle.testkit.runner.BuildResult
import org.gradle.testkit.runner.GradleRunner
import org.gradle.testkit.runner.TaskOutcome

class AbstractTransportVersionFuncTest extends AbstractGradleFuncTest {

    static final String PATCH_BRANCH = "patch/serverless-fix"

    /** Configures the build as a repository which has a branch tracking serverless production. */
    static final String PATCH_BRANCH_PROPERTY = "-Porg.elasticsearch.transport.patchBranch=" + PATCH_BRANCH

    @Override
    GradleRunner gradleRunner(Object... arguments) {
        return gradleRunnerWithEnv(Map.of(), arguments)
    }

    /** Run gradle with the CI branch env vars set to the given values, and stripped when not given. */
    GradleRunner gradleRunnerWithEnv(Map<String, String> ciEnv, Object... arguments) {
        // Strip CI branch env vars so tests are not affected by the branch name the CI build is running on.
        // Tests that explicitly exercise CI behavior pass them in.
        Map<String, String> env = new HashMap<>(System.getenv())
        env.remove("BUILDKITE_BRANCH")
        env.remove("BUILDKITE_PULL_REQUEST_BASE_BRANCH")
        env.putAll(ciEnv)
        return super.gradleRunner(arguments).withEnvironment(env)
    }

    /**
     * Creates the serverless patch branch at the current state, advances main past it with a new
     * transport version, and checks the patch branch back out. Generating on the patch branch must
     * not hand out the id main has already taken.
     */
    void setupPatchBranch() {
        execute("git checkout -b ${PATCH_BRANCH} main")
        execute("git checkout main")
        referableAndReferencedTransportVersion("newer_92", "8124000")
        transportVersionUpperBound("9.2", "newer_92", "8124000")
        commitAll("advance-main")
        execute("git checkout ${PATCH_BRANCH}")
    }

    /**
     * Sets up a branch syncing main into a long-lived target branch, so that the merge-base of the
     * target and the merge-base of main have diverged. The target gets a commit main lacks, main
     * gets two new definitions the target lacks, and the work is left on a branch named test-sync,
     * which has merged main into the target.
     */
    void setupDivergedSync(String target) {
        execute("git checkout -b ${target} main")
        file("lucene.txt").text = "lucene"
        commitAll("lucene-only")

        execute("git checkout main")
        referableAndReferencedTransportVersion("new_a", "8124000")
        referableAndReferencedTransportVersion("new_b", "8125000")
        transportVersionUpperBound("9.2", "new_b", "8125000")
        commitAll("main-definitions")

        execute("git checkout -b test-sync ${target}")
        execute("git merge --no-edit main")
    }

    /**
     * Sets up a long-lived target branch which has merge-base with main diverged from a side branch, and leaves HEAD on a branch
     * named test-sync with the target checked out. Main gets a new definition, the target gets a commit main lacks, and the side
     * branch, which forked before main got its definition, gets a commit of its own with the given file content, so neither main
     * merge-base nor the side branch is an ancestor of the other.
     */
    void setupSideBranch(String target, String sideFileName, String sideFileContent) {
        execute("git checkout -b side main")
        file(sideFileName).text = sideFileContent
        commitAll("side-only")

        execute("git checkout main")
        referableAndReferencedTransportVersion("new_a", "8124000")
        transportVersionUpperBound("9.2", "new_a", "8124000")
        commitAll("main-definitions")

        execute("git checkout -b ${target} main")
        file("lucene.txt").text = "lucene"
        commitAll("lucene-only")
        execute("git checkout -b test-sync")
    }

    /** Starts merging a branch which is not main into the work, and leaves the merge in progress. */
    void setupInProgressMerge(String target) {
        setupSideBranch(target, "side.txt", "side")
        execute("git merge --no-commit --no-ff side")
    }

    /** Starts cherry-picking a commit from a branch which is not main, and leaves the conflicted cherry-pick in progress. */
    void setupInProgressCherryPick(String target) {
        // the side commit adds the same file as the target, so picking it conflicts
        setupSideBranch(target, "lucene.txt", "side")
        execute("git cherry-pick side", testProjectDir.root, true)
    }

    /** Commit the current working tree state, so that it becomes part of the git base. */
    void commitAll(String message) {
        execute("git add .")
        // note the command is split on whitespace, so the message cannot contain spaces
        execute("git commit -m ${message}")
    }

    def javaResource(String project, String path, String content) {
        file("${project}/src/main/resources/${path}").withWriter { writer ->
            writer << content
        }
    }

    def javaSource(String project, String packageName, String className, String imports, String content) {
        String packageSlashes = packageName.replace('.', '/')
        file("${project}/src/main/java/${packageSlashes}/${className}.java").withWriter { writer ->
            writer << """
                package ${packageName};
                ${imports}
                public class ${className} {
                    ${content}
                }
            """
        }
    }

    def referableTransportVersion(String name, String ids) {
        javaResource("myserver", "transport/definitions/referable/" + name + ".csv", ids)
    }

    def unreferableTransportVersion(String name, String id) {
        javaResource("myserver", "transport/definitions/unreferable/" + name + ".csv", id)
    }

    def referableAndReferencedTransportVersion(String name, String ids) {
        return referableAndReferencedTransportVersion(name, ids, "Test${name.capitalize()}")
    }

    def referencedTransportVersion(String name) {
        referencedTransportVersion(name, "Test${name.capitalize()}")
    }

    def referencedTransportVersion(String name, String classname) {
        javaSource("myserver", "org.elasticsearch", classname, "", """
            static final TransportVersion usage = TransportVersion.fromName("${name}");
        """)
    }

    def referableAndReferencedTransportVersion(String name, String ids, String classname) {
        referencedTransportVersion(name, classname)
        referableTransportVersion(name, ids)
    }

    def transportVersionUpperBound(String branch, String name, String id) {
        javaResource("myserver", "transport/upper_bounds/" + branch + ".csv","${name},${id}")
    }

    def validateReferencesFails(String project) {
        return gradleRunner(":${project}:validateTransportVersionReferences").buildAndFail()
    }

    def validateResourcesFails() {
        return gradleRunner(":myserver:validateTransportVersionResources").buildAndFail()
    }

    def assertValidateReferencesFailure(BuildResult result, String project, String expectedOutput) {
        result.task(":${project}:validateTransportVersionReferences").outcome == TaskOutcome.FAILED
        assertOutputContains(result.output, expectedOutput)
    }

    def assertValidateResourcesFailure(BuildResult result, String expectedOutput) {
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.FAILED
        assertOutputContains(result.output, expectedOutput)
    }

    void assertReferableDefinition(String name, String content) {
        File definitionFile = file("myserver/src/main/resources/transport/definitions/referable/${name}.csv")
        assert definitionFile.exists()
        assert definitionFile.text.strip() == content
    }

    void assertReferableDefinitionDoesNotExist(String name) {
        assert file("myserver/src/main/resources/transport/definitions/referable/${name}.csv").exists() == false
    }

    void assertUnreferableDefinition(String name, String content) {
        File definitionFile = file("myserver/src/main/resources/transport/definitions/unreferable/${name}.csv")
        assert definitionFile.exists()
        assert definitionFile.text.strip() == content
    }

    void assertUpperBound(String name, String content) {
        assert file("myserver/src/main/resources/transport/upper_bounds/${name}.csv").text.strip() == content
    }

    void assertNoChanges() {
        String output = execute("git diff")
        assert output.strip().isEmpty() : "Expected no local git changes, but found:${System.lineSeparator()}${output}"
    }

    def setup() {
        internalBuild()
        settingsFile << """
            include ':myserver'
            include ':myplugin'
        """
        versionPropertiesFile.text = versionPropertiesFile.text.replace("9.1.0", "9.2.0")

        file("myserver/build.gradle") << """
            apply plugin: 'java-library'
            apply plugin: 'elasticsearch.transport-version-references'
            apply plugin: 'elasticsearch.transport-version-resources'

            tasks.named('generateTransportVersion') {
                currentUpperBoundName = '9.2'
            }
            tasks.named('validateTransportVersionResources') {
                currentUpperBoundName = '9.2'
            }
        """
        referableAndReferencedTransportVersion("existing_91", "8012000")
        referableAndReferencedTransportVersion("older_92", "8122000")
        referableAndReferencedTransportVersion("existing_92", "8123000,8012001")
        unreferableTransportVersion("initial_9.0.0", "8000000")
        unreferableTransportVersion("initial_9.1.0", "8011000")
        unreferableTransportVersion("initial_8.19.7", "7123001")
        transportVersionUpperBound("9.2", "existing_92", "8123000")
        transportVersionUpperBound("9.1", "existing_92", "8012001")
        transportVersionUpperBound("9.0", "initial_9.0.0", "8000000")
        transportVersionUpperBound("8.19", "initial_8.19.7", "7123001")
        javaResource("myserver", "org/elasticsearch/TransportVersions.csv", """
            9.0.0,8000000
            9.1.0,8012001
        """)
        // a mock version of TransportVersion, just here so we can compile Dummy.java et al
        javaSource("myserver", "org.elasticsearch", "TransportVersion", "", """
            public static TransportVersion fromName(String name) {
                return null;
            }
        """)

        file("myplugin/build.gradle") << """
            apply plugin: 'java-library'
            apply plugin: 'elasticsearch.transport-version-references'

            dependencies {
                implementation project(":myserver")
            }
        """

        // the development branches decide which target branches never need main as a second base
        def branchesFile = file("branches.json")
        branchesFile.text = """
        {
          "branches": [
            { "branch": "main", "version": "9.2.0" },
            { "branch": "9.1", "version": "9.1.1" },
            { "branch": "9.0", "version": "9.0.5" },
            { "branch": "8.19", "version": "8.19.7" }
          ]
        }
        """
        propertiesFile << "\norg.elasticsearch.build.branches-file-location=${branchesFile.absolutePath.replace('\\', '/')}\n"

        setupLocalGitRepo()
        String currentBranch = execute("git branch --show-current")
        if (currentBranch.strip().equals("main") == false) {
            // make sure a main branch exists, some CI doesn't have main set as the default branch
            execute("git checkout -b main")
        }
        execute("git checkout -b test")
    }

    void setupLocalGitRepo() {
        execute("git init")
        execute('git config user.email "build-tool@elastic.co"')
        execute('git config user.name "Build tool"')
        file(".gitignore") << """
        .gradle/
        build/
        """.stripIndent()
        execute("git add .")
        execute('git commit -m "Initial"')
    }
}
