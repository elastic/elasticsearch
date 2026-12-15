/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.transport


import org.gradle.testkit.runner.BuildResult
import org.gradle.testkit.runner.TaskOutcome

class TransportVersionGenerationFuncTest extends AbstractTransportVersionFuncTest {

    def runGenerateAndValidateTask(String... additionalArgs) {
        List<String> args = new ArrayList<>()
        args.add(":myserver:validateTransportVersionResources")
        args.add(":myserver:generateTransportVersion")
        args.addAll(additionalArgs)
        return gradleRunner(args.toArray())
    }

    def runGenerateTask(String... additionalArgs) {
        List<String> args = new ArrayList<>()
        args.add(":myserver:generateTransportVersion")
        args.addAll(additionalArgs)
        return gradleRunner(args.toArray())
    }

    def runValidateTask() {
        return gradleRunner(":myserver:validateTransportVersionResources")
    }

    void assertGenerateSuccess(BuildResult result) {
        assert result.task(":myserver:generateTransportVersion").outcome == TaskOutcome.SUCCESS
    }

    void assertGenerateFailure(BuildResult result, String expectedOutput) {
        assert result.task(":myserver:generateTransportVersion").outcome == TaskOutcome.FAILED
        assertOutputContains(result.output, expectedOutput)
    }

    void assertValidateSuccess(BuildResult result) {
        assert result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    void assertGenerateAndValidateSuccess(BuildResult result) {
        assertGenerateSuccess(result)
        assertValidateSuccess(result)
    }

    def "setup is valid"() {
        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
    }

    def "a definition should be generated when specified by an arg but no code reference exists yet"() {
        when:
        def result = runGenerateTask("--name=new_tv").build()

        then:
        assertGenerateSuccess(result)
        assertReferableDefinition("new_tv", "8124000")
        assertUpperBound("9.2", "new_tv,8124000")

        when:
        referencedTransportVersion("new_tv")
        def validateResult = runValidateTask().build()

        then:
        assertValidateSuccess(validateResult)
    }

    def "a definition should be generated when only a code reference exists"() {
        given:
        referencedTransportVersion("new_tv")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("new_tv", "8124000")
        assertUpperBound("9.2", "new_tv,8124000")
    }

    def "invalid changes to a upper bounds should be reverted"() {
        given:
        transportVersionUpperBound("9.2", "modification", "9000000")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertUpperBound("9.2", "existing_92,8123000")
    }

    def "invalid changes to multiple upper bounds should be reverted"() {
        given:
        transportVersionUpperBound("9.2", "modification", "9000000")
        transportVersionUpperBound("9.1", "modification", "9000000")

        when:
        def result = runGenerateAndValidateTask("--backport-branches=9.1").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertUpperBound("9.2", "existing_92,8123000")
        assertUpperBound("9.1", "existing_92,8012001")
    }

    def "unreferenced referable definition should be reverted"() {
        given:
        referableTransportVersion("test_tv", "8124000")
        transportVersionUpperBound("9.2", "test_tv", "8124000")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinitionDoesNotExist("test_tv")
        assertUpperBound("9.2", "existing_92,8123000")
    }

    def "unreferenced referable definition in multiple branches should be reverted"() {
        given:
        referableTransportVersion("test_tv", "8124000")
        transportVersionUpperBound("9.2", "test_tv", "8124000")
        transportVersionUpperBound("9.1", "test_tv", "8012002")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinitionDoesNotExist("test_tv")
        assertUpperBound("9.2", "existing_92,8123000")
        assertUpperBound("9.1", "existing_92,8012001")
    }

    def "a reference can be renamed"() {
        given:
        referableTransportVersion("first_tv", "8124000")
        transportVersionUpperBound("9.2", "first_tv", "8124000")
        referencedTransportVersion("renamed_tv")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinitionDoesNotExist("first_tv")
        assertReferableDefinition("renamed_tv", "8124000")
        assertUpperBound("9.2", "renamed_tv,8124000")
    }

    def "a reference with a patch version can be renamed"() {
        given:
        referableTransportVersion("first_tv", "8124000,8012002")
        transportVersionUpperBound("9.2", "first_tv", "8124000")
        transportVersionUpperBound("9.1", "first_tv", "8012002")
        referencedTransportVersion("renamed_tv")

        when:
        def result = runGenerateAndValidateTask("--backport-branches=9.1").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinitionDoesNotExist("first_tv")
        assertReferableDefinition("renamed_tv", "8124000,8012002")
        assertUpperBound("9.2", "renamed_tv,8124000")
        assertUpperBound("9.1", "renamed_tv,8012002")
    }

    def "a missing definition will be regenerated"() {
        given:
        referencedTransportVersion("test_tv")
        transportVersionUpperBound("9.2", "test_tv", "8124000")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("test_tv", "8124000")
        assertUpperBound("9.2", "test_tv,8124000")
    }

    def "an upper bound can be regenerated"() {
        given:
        file("myserver/src/main/resources/transport/upper_bounds/9.2.csv").delete()
        referableAndReferencedTransportVersion("test_tv", "8124000")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertUpperBound("9.2", "test_tv,8124000")
    }

    def "branches for definition can be removed"() {
        given:
        // previously generated with 9.1 and 9.2
        referableAndReferencedTransportVersion("test_tv", "8124000,8012002")
        transportVersionUpperBound("9.2", "test_tv", "8124000")
        transportVersionUpperBound("9.1", "test_tv", "8012002")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("test_tv", "8124000")
        assertUpperBound("9.2", "test_tv,8124000")
        assertUpperBound("9.1", "existing_92,8012001")
    }

    def "branches for definition can be added"() {
        given:
        referableAndReferencedTransportVersion("test_tv", "8124000")
        transportVersionUpperBound("9.2", "test_tv", "8124000")

        when:
        def result = runGenerateAndValidateTask("--backport-branches=9.1").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("test_tv", "8124000,8012002")
        assertUpperBound("9.2", "test_tv,8124000")
        assertUpperBound("9.1", "test_tv,8012002")
    }

    def "unreferenced definitions are removed"() {
        given:
        referableTransportVersion("test_tv", "8124000,8012002")
        transportVersionUpperBound("9.2", "test_tv", "8124000")
        transportVersionUpperBound("9.1", "test_tv", "8012002")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinitionDoesNotExist("test_tv")
        assertUpperBound("9.2", "existing_92,8123000")
        assertUpperBound("9.1", "existing_92,8012001")
    }

    def "merge conflicts in latest files can be regenerated"() {
        given:
        file("myserver/src/main/resources/transport/upper_bounds/9.2.csv").text =
            """
            <<<<<<< HEAD
            existing_92,8123000
            =======
            second_tv,8123000
            >>>>>> name
            """.strip()
        referableAndReferencedTransportVersion("second_tv", "8123000")
        assert file("myserver/src/main/resources/transport/upper_bounds/9.2.csv").text.contains("<<<<<<<")

        when:
        def result = runGenerateAndValidateTask("--name=second_tv", ).build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("existing_92", "8123000,8012001")
        assertReferableDefinition("second_tv", "8124000")
        assertUpperBound("9.2", "second_tv,8124000")
    }

    def "branches param order does not matter"() {
        given:
        referencedTransportVersion("test_tv")

        when:
        def result = runGenerateAndValidateTask("--backport-branches=9.0,9.1").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("test_tv", "8124000,8012002,8000001")
        assertUpperBound("9.2", "test_tv,8124000")
        assertUpperBound("9.1", "test_tv,8012002")
        assertUpperBound("9.0", "test_tv,8000001")
    }

    def "if the files for a new definition already exist, no change should occur"() {
        given:
        transportVersionUpperBound("9.2", "test_tv", "8124000")
        referableAndReferencedTransportVersion("test_tv", "8124000")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("test_tv", "8124000")
        assertUpperBound("9.2", "test_tv,8124000")
    }

    def "can add backport to latest upper bound"() {
        when:
        def result = runGenerateAndValidateTask("--name=existing_92", "--backport-branches=9.1,9.0").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("existing_92", "8123000,8012001,8000001")
        assertUpperBound("9.2", "existing_92,8123000")
        assertUpperBound("9.1", "existing_92,8012001")
        assertUpperBound("9.0", "existing_92,8000001")
    }

    def "can add backport to older definition"() {
        given:
        execute("git checkout main")
        referableAndReferencedTransportVersion("latest_tv", "8124000,8012002")
        transportVersionUpperBound("9.2", "latest_tv", "8124000")
        transportVersionUpperBound("9.1", "latest_tv", "8012002")
        execute("git add .")
        execute("git commit -m added")
        execute("git checkout -b mybranch")

        when:
        def result = runGenerateAndValidateTask("--name=existing_92", "--backport-branches=9.1,9.0").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("existing_92", "8123000,8012001,8000001")
        assertUpperBound("9.2", "latest_tv,8124000")
        assertUpperBound("9.1", "latest_tv,8012002")
        assertUpperBound("9.0", "existing_92,8000001")
    }

    def "a different increment can be specified"() {
        given:
        referencedTransportVersion("new_tv")
        file("myserver/build.gradle") << """
            tasks.named('validateTransportVersionResources') {
                shouldValidateDensity = false
                shouldValidatePrimaryIdNotPatch = false
            }
        """

        when:
        def result = runGenerateAndValidateTask("--increment=100").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("new_tv", "8123100")
        assertUpperBound("9.2", "new_tv,8123100")
    }

    def "a non-positive increment should fail"() {
        given:
        referencedTransportVersion("new_tv")

        when:
        def result = runGenerateTask("--increment=0").buildAndFail()

        then:
        assertOutputContains(result.output, "Invalid increment 0, must be a positive integer")
    }

    def "an increment larger than 1000 should fail"() {
        given:
        referencedTransportVersion("new_tv")

        when:
        def result = runGenerateTask("--increment=1001").buildAndFail()

        then:
        assertOutputContains(result.output, "Invalid increment 1001, must be no larger than 1000")
    }

    def "a new definition exists and is in the latest file, but the version id is wrong and needs to be updated"(){
        given:
        referableAndReferencedTransportVersion("new_tv", "1000000")
        transportVersionUpperBound("9.2", "new_tv", "1000000")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("new_tv", "8124000")
        assertUpperBound("9.2", "new_tv,8124000")
    }

    def "backport branches is optional"() {
        given:
        referencedTransportVersion("new_tv")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("new_tv", "8124000")
        assertUpperBound("9.2", "new_tv,8124000")
    }

    def "deleted upper bounds files are restored"() {
        given:
        file("myserver/src/main/resources/transport/upper_bounds/9.2.csv").delete()

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertUpperBound("9.2", "existing_92,8123000")
    }

    def "upper bounds files must exist for backport branches"() {
        when:
        def result = runGenerateTask("--name", "new_tv", "--backport-branches=9.1,8.13,7.17,6.0").buildAndFail()

        then:
        assertGenerateFailure(result, "Missing upper bounds files for branches [6.0, 7.17, 8.13], known branches are [8.19, 9.0, 9.1, 9.2]")
    }

    def "name can be found from committed definition"() {
        given:
        referableAndReferencedTransportVersion("new_tv", "8123000")
        execute("git add .")
        execute("git commit -m added")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertUpperBound("9.2", "new_tv,8124000")
        assertReferableDefinition("new_tv", "8124000")
    }

    def "name can be found from staged definition"() {
        given:
        referableAndReferencedTransportVersion("new_tv", "8123000")
        execute("git add .")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertUpperBound("9.2", "new_tv,8124000")
        assertReferableDefinition("new_tv", "8124000")
    }

    def "alternate upper bound larger"() {
        given:
        referencedTransportVersion("new_tv")
        file("myserver/alt_upper_bound.csv").text = "some_tv,8126000"
        file("myserver/build.gradle") << """
            tasks.named('generateTransportVersion') {
                alternateUpperBoundFile = project.file("alt_upper_bound.csv")
            }
            tasks.named('validateTransportVersionResources') {
                shouldValidateDensity = false
            }
        """

        when:
        def result = runGenerateAndValidateTask().build()
        then:
        assertGenerateAndValidateSuccess(result)
        assertUpperBound("9.2", "new_tv,8127000")
        assertReferableDefinition("new_tv", "8127000")
    }

    def "alternate upper bound less"() {
        given:
        referencedTransportVersion("new_tv")
        file("myserver/alt_upper_bound.csv").text = "some_tv,8122100"
        file("myserver/build.gradle") << """
            tasks.named('generateTransportVersion') {
                alternateUpperBoundFile = project.file("alt_upper_bound.csv")
            }
            tasks.named('validateTransportVersionResources') {
                shouldValidateDensity = false
            }
        """

        when:
        def result = runGenerateAndValidateTask().build()
        then:
        assertGenerateAndValidateSuccess(result)
        assertUpperBound("9.2", "new_tv,8124000")
        assertReferableDefinition("new_tv", "8124000")
    }

    def "generation is idempotent on upstream changes"() {
        given:
        execute("git checkout main")
        referableAndReferencedTransportVersion("new_tv", "8124000")
        transportVersionUpperBound("9.2", "new_tv", "8124000")
        execute("git add .")
        execute("git commit -m update")
        execute("git checkout test")

        when:
        def result = runGenerateAndValidateTask().build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertUpperBound("9.2", "existing_92,8123000")
    }

    def "generation cannot run on release branch"() {
        given:
        file("myserver/build.gradle") << """
            tasks.named('generateTransportVersion') {
                currentUpperBoundName = '9.1'
            }
        """

        when:
        def result = runGenerateTask().buildAndFail()

        then:
        assertGenerateFailure(result, "Transport version generation cannot run on release branches")
    }

    def "a patch id is generated when a PR targets the patch branch"() {
        given:
        setupPatchBranch()
        referencedTransportVersion("new_tv")

        when:
        def result = gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", PATCH_BRANCH),
            ":myserver:generateTransportVersion", ":myserver:validateTransportVersionResources", PATCH_BRANCH_PROPERTY).build()

        then:
        assertGenerateAndValidateSuccess(result)
        // the id main already took, 8124000, must not be reused, and the next base must not be claimed either
        assertReferableDefinition("new_tv", "8123001")
        assertUpperBound("9.2", "new_tv,8123001")
    }

    def "a patch id is generated when the patch flag is used outside of CI"() {
        given:
        setupPatchBranch()
        referencedTransportVersion("new_tv")

        when:
        def result = runGenerateAndValidateTask("--patch", PATCH_BRANCH_PROPERTY).build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("new_tv", "8123001")
        assertUpperBound("9.2", "new_tv,8123001")
    }

    def "a patch id is based on the patch branch upper bound"() {
        given:
        setupPatchBranch()
        referableAndReferencedTransportVersion("first_fix", "8123001")
        transportVersionUpperBound("9.2", "first_fix", "8123001")
        commitAll("first-fix")
        referencedTransportVersion("second_fix")

        when:
        def result = gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", PATCH_BRANCH),
            ":myserver:generateTransportVersion", ":myserver:validateTransportVersionResources", PATCH_BRANCH_PROPERTY).build()

        then:
        assertGenerateAndValidateSuccess(result)
        // based on the patch branch's 8123001, not main's base and not first_fix's id again
        assertReferableDefinition("second_fix", "8123002")
        assertUpperBound("9.2", "second_fix,8123002")
    }

    def "patch generation is idempotent"() {
        given:
        setupPatchBranch()
        referencedTransportVersion("new_tv")

        when:
        runGenerateTask("--patch", PATCH_BRANCH_PROPERTY).build()
        def result = runGenerateAndValidateTask("--patch", PATCH_BRANCH_PROPERTY).build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("new_tv", "8123001")
        assertUpperBound("9.2", "new_tv,8123001")
    }

    def "a patch id cannot roll over into the next base"() {
        given:
        setupPatchBranch()
        referableAndReferencedTransportVersion("last_patch", "8123999")
        transportVersionUpperBound("9.2", "last_patch", "8123999")
        commitAll("exhaust-the-base")
        referencedTransportVersion("new_tv")

        when:
        def result = gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", PATCH_BRANCH),
            ":myserver:generateTransportVersion", PATCH_BRANCH_PROPERTY).buildAndFail()

        then:
        assertGenerateFailure(result, "Exhausted the patch ids for base 8123000")
    }

    def "a patch branch fix can also be backported"() {
        given:
        setupPatchBranch()
        referencedTransportVersion("new_tv")

        when:
        // note --backport-branches binds to the task it follows, so generate must come last
        def result = gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", PATCH_BRANCH),
            ":myserver:validateTransportVersionResources", ":myserver:generateTransportVersion",
            "--backport-branches=9.1", PATCH_BRANCH_PROPERTY).build()

        then:
        assertGenerateAndValidateSuccess(result)
        // a patch id for the patch branch, and a patch id for the release branch as usual
        assertReferableDefinition("new_tv", "8123001,8012002")
        assertUpperBound("9.2", "new_tv,8123001")
        assertUpperBound("9.1", "new_tv,8012002")
    }

    def "the patch branch is ignored when the repository does not configure one"() {
        given:
        setupPatchBranch()
        referencedTransportVersion("new_tv")

        when:
        // no patchBranch property, as in serverless, so the base is incremented as normal
        def result = gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", PATCH_BRANCH),
            ":myserver:generateTransportVersion").build()

        then:
        assertGenerateSuccess(result)
        assertReferableDefinition("new_tv", "8124000")
        assertUpperBound("9.2", "new_tv,8124000")
    }

    def "generation after a merge of main numbers after the definitions from main"() {
        given:
        setupDivergedSync("lucene_snapshot")
        referencedTransportVersion("branch_own")

        when:
        def result = gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", "lucene_snapshot"),
            ":myserver:generateTransportVersion").build()

        then:
        assertGenerateSuccess(result)
        assertReferableDefinition("branch_own", "8126000")
        assertUpperBound("9.2", "branch_own,8126000")
    }

    def "validation after generation sees the generated files as changed in two base mode"() {
        given:
        setupDivergedSync("lucene_snapshot")
        referencedTransportVersion("branch_own")

        when:
        // the upper bound is rewritten by generation, so it must no longer be seen as identical to the one from main
        def result = gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", "lucene_snapshot"),
            ":myserver:generateTransportVersion", ":myserver:validateTransportVersionResources").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("branch_own", "8126000")
        assertUpperBound("9.2", "branch_own,8126000")
    }

    def "generation is idempotent in two base mode"() {
        given:
        setupDivergedSync("lucene_snapshot")
        referencedTransportVersion("branch_own")
        def env = Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", "lucene_snapshot")
        gradleRunnerWithEnv(env, ":myserver:generateTransportVersion").build()

        when:
        def result = gradleRunnerWithEnv(env, ":myserver:generateTransportVersion", ":myserver:validateTransportVersionResources").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("branch_own", "8126000")
        assertUpperBound("9.2", "branch_own,8126000")
    }

    def "generation after a merge of main numbers after the definitions only on the target"() {
        given:
        setupSyncWithTargetDefinition()
        referencedTransportVersion("branch_own")

        when:
        def result = gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", "lucene_snapshot"),
            ":myserver:generateTransportVersion", ":myserver:validateTransportVersionResources").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinition("target_tv", "8124000")
        assertReferableDefinition("branch_own", "8125000")
        assertUpperBound("9.2", "branch_own,8125000")
    }

    def "renaming after a merge of main still numbers after the definitions only on the target"() {
        given:
        setupSyncWithTargetDefinition()
        def env = Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", "lucene_snapshot")
        referencedTransportVersion("branch_own", "TestOwn")
        gradleRunnerWithEnv(env, ":myserver:generateTransportVersion").build()
        referencedTransportVersion("renamed_own", "TestOwn")

        when:
        // the upper bound now differs from both bases, but must still not be numbered after main's upper bound alone
        def result = gradleRunnerWithEnv(env, ":myserver:generateTransportVersion", ":myserver:validateTransportVersionResources").build()

        then:
        assertGenerateAndValidateSuccess(result)
        assertReferableDefinitionDoesNotExist("branch_own")
        assertReferableDefinition("renamed_own", "8125000")
        assertUpperBound("9.2", "renamed_own,8125000")
    }

    /**
     * Sets up a branch syncing main into a long-lived target branch which has a definition main lacks, while main only has a change
     * without transport versions, so the merge-bases have diverged and main's upper bound is older than the target's.
     */
    void setupSyncWithTargetDefinition() {
        execute("git checkout -b lucene_snapshot main")
        referableAndReferencedTransportVersion("target_tv", "8124000")
        transportVersionUpperBound("9.2", "target_tv", "8124000")
        commitAll("target-definition")

        execute("git checkout main")
        file("main.txt").text = "main"
        commitAll("main-only")

        execute("git checkout -b test-sync lucene_snapshot")
        execute("git merge --no-edit main")
    }
}
