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
import org.gradle.testkit.runner.GradleRunner
import org.gradle.testkit.runner.TaskOutcome

class TransportVersionValidationFuncTest extends AbstractTransportVersionFuncTest {

    def "test setup works"() {
        when:
        def result = gradleRunner("validateTransportVersionResources", "validateTransportVersionReferences").build()
        then:
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
        result.task(":myserver:validateTransportVersionReferences").outcome == TaskOutcome.SUCCESS
        result.task(":myplugin:validateTransportVersionReferences").outcome == TaskOutcome.SUCCESS
    }

    def "definitions must be referenced"() {
        given:
        javaSource("myplugin", "org.elasticsearch.plugin", "MyPlugin",
            "import org.elasticsearch.TransportVersion;", """
            static final TransportVersion dne = TransportVersion.fromName("dne");
        """)
        when:
        def result = validateReferencesFails("myplugin")
        then:
        assertValidateReferencesFailure(result, "myplugin", "TransportVersion.fromName(\"dne\") was used at " +
                "org.elasticsearch.plugin.MyPlugin line 6, but lacks a transport version definition.")
    }

    def "references must be defined"() {
        given:
        referableTransportVersion("not_used", "1000000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/not_used.csv] is not referenced")
    }

    def "names must be lowercase alphanum or underscore"() {
        given:
        referableAndReferencedTransportVersion("${name}", "8100000", "TestNames")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/${name}.csv] does not have a valid name, " +
            "must be lowercase alphanumeric and underscore")

        where:
        name << ["CapitalTV", "spaces tv", "trailing_spaces_tv ", "hyphen-tv", "period.tv"]
    }

    def "definitions contain at least one id"() {
        given:
        referableAndReferencedTransportVersion("empty", "")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/empty.csv] does not contain any ids")
    }

    def "definitions have ids in descending order"() {
        given:
        referableAndReferencedTransportVersion("out_of_order", "8100000,8200000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/out_of_order.csv] does not have ordered ids")
    }

    def "definition ids are unique"() {
        given:
        referableAndReferencedTransportVersion("duplicate", "8123000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/existing_92.csv] contains id 8123000 already defined in " +
            "[myserver/src/main/resources/transport/definitions/referable/duplicate.csv]")
    }

    def "definitions have bwc ids with non-zero patch part"() {
        given:
        referableAndReferencedTransportVersion("patched", "8200000,8100000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/patched.csv] contains bwc id [8100000] with a patch part of 0")
    }

    def "definitions have primary ids which cannot change"() {
        given:
        referableTransportVersion("existing_92", "8500000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/existing_92.csv] has modified primary id from 8123000 to 8500000")
    }

    def "cannot change committed ids to a branch"() {
        given:
        referableTransportVersion("existing_92", "8123000,8012002")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/existing_92.csv] has modified patch id from 8012001 to 8012002")
    }

    def "cannot change committed ids"() {
        given:
        referableTransportVersion("existing_92", "8123000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/existing_92.csv] has removed id 8012001")
    }

    def "upper bounds files must reference defined name"() {
        given:
        transportVersionUpperBound("9.2", "dne", "8123000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version upper bound file " +
            "[myserver/src/main/resources/transport/upper_bounds/9.2.csv] contains transport version name [dne] which is not defined")
    }

    def "upper bound files id must exist in definition"() {
        given:
        transportVersionUpperBound("9.2", "existing_92", "8124000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version upper bound file " +
            "[myserver/src/main/resources/transport/upper_bounds/9.2.csv] has id 8124000 which is not in definition " +
            "[myserver/src/main/resources/transport/definitions/referable/existing_92.csv]")
    }

    def "upper bound files have latest id within base"() {
        given:
        transportVersionUpperBound("9.0", "seemingly_latest", "8110001")
        referableAndReferencedTransportVersion("original", "8110000")
        referableAndReferencedTransportVersion("seemingly_latest", "8111000,8110001")
        referableAndReferencedTransportVersion("actual_latest", "8112000,8110002")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version upper bound file " +
            "[myserver/src/main/resources/transport/upper_bounds/9.0.csv] has id 8110001 from [seemingly_latest] with base 8110000 " +
            "but another id 8110002 from [actual_latest] is later for that base")
    }

    def "upper bound files cannot change base id"() {
        given:
        referableAndReferencedTransportVersion("original", "8013000")
        referableAndReferencedTransportVersion("patch", "8015000,8013001")
        transportVersionUpperBound("9.1", "patch", "8013001")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version upper bound file " +
            "[myserver/src/main/resources/transport/upper_bounds/9.1.csv] modifies base id from 8012000 to 8013000")
    }

    def "ids must be dense"() {
        given:
        referableAndReferencedTransportVersion("original", "8013000")
        referableAndReferencedTransportVersion("patch1", "8015000,8013002")
        transportVersionUpperBound("9.0", "patch1", "8013002")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version base id 8013000 is missing patch ids between 8013000 and 8013002")
    }

    def "primary id must not be patch version"() {
        given:
        referableAndReferencedTransportVersion("patch", "8015001")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/patch.csv] has patch version 8015001 as primary id")
    }

    def "unreferable directory is optional"() {
        given:
        file("myserver/src/main/resources/transport/unreferable/initial_9_0_0.csv").delete()
        file("myserver/src/main/resources/transport/unreferable").deleteDir()
        when:
        def result = gradleRunner(":myserver:validateTransportVersionResources").build()
        then:
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    def "upper bound can refer to an unreferable definition"() {
        given:
        unreferableTransportVersion("initial_9.3.0", "8124000")
        transportVersionUpperBound("9.3", "initial_9.3.0", "8124000")
        when:
        def result = gradleRunner(":myserver:validateTransportVersionResources").build()
        then:
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    def "referable and unreferable definitions cannot have the same name"() {
        given:
        unreferableTransportVersion("existing_92", "10000000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
                "[myserver/src/main/resources/transport/definitions/referable/existing_92.csv] " +
                "has same name as unreferable definition " +
                "[myserver/src/main/resources/transport/definitions/unreferable/existing_92.csv]")
    }

    def "unreferable definitions can have primary ids that are patches"() {
        given:
        unreferableTransportVersion("initial_7.0.1", "7000001")
        when:
        def result = gradleRunner(":myserver:validateTransportVersionResources").build()
        then:
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    def "highest id in an referable definition should exist in an upper bounds file"() {
        given:
        referableAndReferencedTransportVersion("some_tv", "8124000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result,
            "was added but no corresponding upper bounds file was changed")
    }

    def "highest id in an unreferable definition should exist in an upper bounds file"() {
        given:
        unreferableTransportVersion("initial_9.3.0", "8124000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/unreferable/initial_9.3.0.csv] " +
            "has the highest transport version id [8124000] but is not present in any upper bounds files")
    }

    def "primary ids cannot jump ahead too fast"() {
        given:
        referableAndReferencedTransportVersion("some_tv", "8125000")
        transportVersionUpperBound("9.2", "some_tv", "8125000")

        when:
        def result = validateResourcesFails()

        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/some_tv.csv] " +
            "has primary id 8125000 which is more than maximum increment 1000 from id 8123000 in definition " +
            "[myserver/src/main/resources/transport/definitions/referable/existing_92.csv]"
        )
    }

    def "primary id checks skipped on release branch"() {
        given:
        file("myserver/build.gradle") << """
            tasks.named('validateTransportVersionResources') {
                currentUpperBoundName = '9.1'
            }
        """
        referableAndReferencedTransportVersion("some_tv", "8125000")
        transportVersionUpperBound("9.2", "some_tv", "8125000")

        when:
        def result = gradleRunner("validateTransportVersionResources").build()

        then:
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    def "only current upper bound validated on release branch"() {
        given:
        file("myserver/build.gradle") << """
            tasks.named('validateTransportVersionResources') {
                currentUpperBoundName = '9.0'
            }
        """
        referableAndReferencedTransportVersion("some_tv", "8124000,8012004")
        transportVersionUpperBound("9.1", "some_tv", "8012004")

        when:
        def result = gradleRunner("validateTransportVersionResources").build()

        then:
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    void baseBranchSetup() {
        // create 9.1 branch
        execute("git checkout -b 9.1")
        // setup 9.1 upper bound as if 9.2 was just branched, so no patches yet
        unreferableTransportVersion("initial_9.1.0", "8013000")
        transportVersionUpperBound("9.1", "initial_9.1.0", "8013000")
        execute("git add .")
        execute("git commit -m initial")

        // advance main branch
        execute("git checkout main")
        unreferableTransportVersion("initial_9.1.0", "8013000")
        referableAndReferencedTransportVersion("new_tv", "8124000,8013001")
        transportVersionUpperBound("9.2", "new_tv", "8124000")
        transportVersionUpperBound("9.1", "new_tv", "8013001")
        execute("git add .")
        execute("git commit -m update")

        // create a 9.1 backport
        execute("git checkout 9.1")
        execute("git checkout -b test_9.1")
        referableAndReferencedTransportVersion("new_tv", "8124000,8013001")
        transportVersionUpperBound("9.2", "new_tv", "8124000")
        transportVersionUpperBound("9.1", "new_tv", "8013001")
        file("myserver/build.gradle") << """
            tasks.named('validateTransportVersionResources') {
                currentUpperBoundName = '9.1'
            }
        """
    }

    def "modification checks use PR base branch in CI"() {
        given:
        baseBranchSetup()

        when:
        def result = gradleRunner("validateTransportVersionResources")
            .withEnvironment(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", "9.1", "BUILDKITE_BRANCH", "foobar")).build()

        then:
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    def "modification checks use buildkite base branch in CI if not in PR"() {
        given:
        baseBranchSetup()

        when:
        def result = gradleRunner("validateTransportVersionResources")
            .withEnvironment(Map.of("BUILDKITE_BRANCH", "9.1")).build()

        then:
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    def "new definition must have corresponding upper bound change"() {
        given:
        referableAndReferencedTransportVersion("some_new_tv", "8124000")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result,
            "was added but no corresponding upper bounds file was changed")
    }

    def "new definition must use increment"() {
        given:
        file("myserver/build.gradle") << """
            tasks.named('generateTransportVersion') {
                increment = 100
            }
            tasks.named('validateTransportVersionResources') {
                shouldValidatePrimaryIdNotPatch = false
            }
        """
        referableAndReferencedTransportVersion("some_new_tv", "8123050")
        transportVersionUpperBound("9.2", "some_new_tv", "8123050")
        when:
        def result = validateResourcesFails()
        then:
        assertValidateResourcesFailure(result,
            "has primary id 8123050 which is not aligned to increment 100")
    }

    def "new definition on the patch branch must be a patch id"() {
        given:
        setupPatchBranch()
        referableAndReferencedTransportVersion("some_new_tv", "8124000")
        transportVersionUpperBound("9.2", "some_new_tv", "8124000")

        when:
        def result = gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", PATCH_BRANCH),
            ":myserver:validateTransportVersionResources", PATCH_BRANCH_PROPERTY).buildAndFail()

        then:
        assertValidateResourcesFailure(result, "has primary id 8124000 which is not a patch id." +
            " Transport versions added on the serverless patch branch must be patch ids." +
            " Run ./gradlew generateTransportVersion --patch")
    }

    def "a patch id is valid on the patch branch"() {
        given:
        setupPatchBranch()
        referableAndReferencedTransportVersion("some_new_tv", "8123001")
        transportVersionUpperBound("9.2", "some_new_tv", "8123001")

        when:
        def result = gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", PATCH_BRANCH),
            ":myserver:validateTransportVersionResources", PATCH_BRANCH_PROPERTY).build()

        then:
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    def "a patch id merged back from the patch branch stays valid"() {
        given:
        // put a patch id on main, as merging the patch branch back into it would
        execute("git checkout main")
        referableAndReferencedTransportVersion("merged_fix", "8123001")
        transportVersionUpperBound("9.2", "merged_fix", "8123001")
        commitAll("merge-back-the-patch")
        execute("git checkout -b after-merge-back")

        when:
        def result = gradleRunner(":myserver:validateTransportVersionResources", PATCH_BRANCH_PROPERTY).build()

        then:
        result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    // The tests below cover changes which sync main into a long-lived branch, where the merge-base with the target branch and the
    // merge-base with main have diverged, so both are used as the base of the change.

    static final String TWO_BASE_LOG = "using main merge-base as second transport version base"
    static final String ADDED_WITHOUT_UPPER_BOUND = "was added but no corresponding upper bounds file was changed"

    GradleRunner validateRunner(String target, Object... additionalArgs) {
        List<Object> args = [":myserver:validateTransportVersionResources", "--info"]
        args.addAll(additionalArgs)
        return gradleRunnerWithEnv(Map.of("BUILDKITE_PULL_REQUEST_BASE_BRANCH", target), args.toArray())
    }

    void assertValidateSucceeded(BuildResult result) {
        assert result.task(":myserver:validateTransportVersionResources").outcome == TaskOutcome.SUCCESS
    }

    void assertTwoBaseMode(BuildResult result) {
        assertOutputContains(result.output, TWO_BASE_LOG)
    }

    void assertSingleBaseMode(BuildResult result) {
        assertOutputMissing(result.output, TWO_BASE_LOG)
    }

    def "a pull request into main uses a single base"() {
        given:
        referableAndReferencedTransportVersion("some_new_tv", "8124000")

        when:
        def result = validateRunner("main").buildAndFail()

        then:
        assertValidateResourcesFailure(result, ADDED_WITHOUT_UPPER_BOUND)
        assertSingleBaseMode(result)
    }

    def "merging main into a diverged branch ignores definitions which came from main"() {
        given:
        setupDivergedSync("lucene_snapshot")

        when:
        def result = validateRunner("lucene_snapshot").build()

        then:
        assertValidateSucceeded(result)
        assertTwoBaseMode(result)
    }

    def "merging main into a diverged branch fails when the base ref is overridden"() {
        given:
        setupDivergedSync("lucene_snapshot")

        when:
        def result = validateRunner("lucene_snapshot", "-Porg.elasticsearch.transport.baseRef=lucene_snapshot").buildAndFail()

        then:
        assertValidateResourcesFailure(result, ADDED_WITHOUT_UPPER_BOUND)
        assertSingleBaseMode(result)
    }

    def "a definition added by the diverged branch itself must have an upper bound"() {
        given:
        setupDivergedSync("lucene_snapshot")
        referableAndReferencedTransportVersion("branch_own", "8126000")

        when:
        def result = validateRunner("lucene_snapshot").buildAndFail()

        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/branch_own.csv] " + ADDED_WITHOUT_UPPER_BOUND)
        assertTwoBaseMode(result)
    }

    def "a definition added by the diverged branch itself is valid with an upper bound"() {
        given:
        setupDivergedSync("lucene_snapshot")
        referableAndReferencedTransportVersion("branch_own", "8126000")
        transportVersionUpperBound("9.2", "branch_own", "8126000")

        when:
        def result = validateRunner("lucene_snapshot").build()

        then:
        assertValidateSucceeded(result)
        assertTwoBaseMode(result)
    }

    def "content of definitions from main is compared to main's version"() {
        given:
        setupDivergedSync("lucene_snapshot")
        referableTransportVersion("new_a", "8124500")

        when:
        def result = validateRunner("lucene_snapshot").buildAndFail()

        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/new_a.csv] has modified primary id from 8124000 to 8124500")
        assertTwoBaseMode(result)
    }

    def "a branch whose tip already contains main uses a single base"() {
        given:
        execute("git checkout -b lucene_snapshot main")
        file("lucene.txt").text = "lucene"
        commitAll("lucene-only")
        execute("git checkout main")
        referableAndReferencedTransportVersion("new_a", "8124000")
        transportVersionUpperBound("9.2", "new_a", "8124000")
        commitAll("main-definitions")
        execute("git checkout lucene_snapshot")
        execute("git merge --no-edit main")
        execute("git checkout -b test-pr")
        referableAndReferencedTransportVersion("some_new_tv", "8125000")

        when:
        def result = validateRunner("lucene_snapshot").buildAndFail()

        then:
        assertValidateResourcesFailure(result, ADDED_WITHOUT_UPPER_BOUND)
        assertSingleBaseMode(result)
    }

    def "a backport cannot revert an id shipped on the release branch"() {
        given:
        execute("git checkout -b 9.1")
        referableTransportVersion("existing_92", "8123000,8012001,8000001")
        transportVersionUpperBound("9.0", "existing_92", "8000001")
        commitAll("release-patch")
        execute("git checkout -b test_9.1")
        // revert to the content at the fork point with main
        referableTransportVersion("existing_92", "8123000,8012001")
        transportVersionUpperBound("9.0", "initial_9.0.0", "8000000")

        when:
        def result = validateRunner("9.1").buildAndFail()

        then:
        assertValidateResourcesFailure(result, "Transport version definition file " +
            "[myserver/src/main/resources/transport/definitions/referable/existing_92.csv] has removed id 8000001")
        assertSingleBaseMode(result)
    }

    def "a release branch pull request based on main uses a single base"() {
        given:
        execute("git checkout -b 9.1 main")
        execute("git checkout main")
        referableAndReferencedTransportVersion("new_a", "8124000")
        transportVersionUpperBound("9.2", "new_a", "8124000")
        commitAll("main-definitions")
        execute("git checkout -b test_9.1")

        when:
        def result = validateRunner("9.1").build()

        then:
        // main's new definition is a change relative to the release branch, as it was before using a second base. It is valid
        // since main's upper bound change is also relative to the release branch. What matters is that main is not used as a base.
        assertValidateSucceeded(result)
        assertSingleBaseMode(result)
    }

    def "a release branch target does not need main"() {
        given:
        execute("git checkout -b 9.1 main")
        execute("git checkout -b test_9.1")
        // there is no merge-base with main to find, but it must not be needed for a release branch
        execute("git branch -m main renamed_main")

        when:
        def result = validateRunner("9.1").build()

        then:
        assertValidateSucceeded(result)
        assertSingleBaseMode(result)
    }

    def "reverting a branch only change to main's version is accepted in two base mode"() {
        given:
        execute("git checkout -b lucene_snapshot main")
        referableTransportVersion("existing_92", "8123000,8012001,8000001")
        transportVersionUpperBound("9.0", "existing_92", "8000001")
        commitAll("lucene-only")
        execute("git checkout main")
        referableAndReferencedTransportVersion("new_a", "8124000")
        transportVersionUpperBound("9.2", "new_a", "8124000")
        commitAll("main-definitions")
        execute("git checkout -b test-sync lucene_snapshot")
        execute("git merge --no-edit main")

        // This pins limitation 5 of the comment on TransportVersionResourcesService#getChangeSet: matching main's version again is
        // accepted in two base mode, even though it removes an id from the point of view of the target branch.
        referableTransportVersion("existing_92", "8123000,8012001")
        transportVersionUpperBound("9.0", "initial_9.0.0", "8000000")
        commitAll("revert-to-main")

        when:
        def result = validateRunner("lucene_snapshot").build()

        then:
        assertValidateSucceeded(result)
        assertTwoBaseMode(result)
    }

    def "re-adding a file deleted on the branch with main's content is accepted in two base mode"() {
        given:
        execute("git checkout -b lucene_snapshot main")
        execute("git rm myserver/src/main/resources/transport/definitions/referable/existing_91.csv")
        execute("git rm myserver/src/main/java/org/elasticsearch/TestExisting_91.java")
        commitAll("lucene-only")
        execute("git checkout main")
        referableAndReferencedTransportVersion("new_a", "8124000")
        transportVersionUpperBound("9.2", "new_a", "8124000")
        commitAll("main-definitions")
        execute("git checkout -b test-sync lucene_snapshot")
        execute("git merge --no-edit main")

        // This pins limitation 5 of the comment on TransportVersionResourcesService#getChangeSet: matching main's version again is
        // accepted in two base mode, even though the definition looks new from the point of view of the target branch.
        referableAndReferencedTransportVersion("existing_91", "8012000")
        commitAll("re-add-from-main")

        when:
        def result = validateRunner("lucene_snapshot").build()

        then:
        assertValidateSucceeded(result)
        assertTwoBaseMode(result)
    }

    def "a second base which cannot be computed fails"() {
        given:
        execute("git checkout -b lucene_snapshot main")
        file("lucene.txt").text = "lucene"
        commitAll("lucene-only")
        execute("git checkout -b test-pr")
        referableAndReferencedTransportVersion("some_new_tv", "8124000")
        // without main there is no merge-base with main
        execute("git branch -m main renamed_main")

        when:
        def result = validateRunner("lucene_snapshot").buildAndFail()

        then:
        assertOutputContains(result.output, "git command failed")
        assertOutputContains(result.output, "merge-base main HEAD")
    }

    def "a second base without an available tree fails"() {
        given:
        setupDivergedSync("lucene_snapshot")
        // remove the root tree of the main merge-base, as would be missing in a shallow clone
        String tree = execute("git rev-parse main^{tree}").strip()
        assert new File(testProjectDir.root, ".git/objects/${tree.substring(0, 2)}/${tree.substring(2)}").delete()

        when:
        def result = validateRunner("lucene_snapshot").buildAndFail()

        then:
        assertOutputContains(result.output, "git command failed")
        assertOutputContains(result.output, "cat-file -e")
    }

    def "the diff against the second base is split into chunks"() {
        given:
        setupDivergedSync("lucene_snapshot")

        when:
        // the sync changes 3 resources, so they can't all fit in one diff command
        def result = validateRunner("lucene_snapshot", "-Porg.elasticsearch.transport.diffChunkSize=2").build()

        then:
        assertValidateSucceeded(result)
        assertTwoBaseMode(result)
    }

    def "merging a branch which is not main uses a single base"() {
        given:
        setupInProgressMerge("lucene_snapshot")

        when:
        def result = validateRunner("lucene_snapshot").build()

        then:
        assertValidateSucceeded(result)
        assertSingleBaseMode(result)
    }

    def "cherry picking from a branch which is not main uses a single base"() {
        given:
        setupInProgressCherryPick("lucene_snapshot")

        when:
        def result = validateRunner("lucene_snapshot").build()

        then:
        assertValidateSucceeded(result)
        assertSingleBaseMode(result)
    }

    def "an untracked definition with the content from main is not considered added"() {
        given:
        setupDivergedSync("lucene_snapshot")
        // the file stays in the working tree, but git no longer knows about it
        execute("git rm --cached myserver/src/main/resources/transport/definitions/referable/new_a.csv")

        when:
        def result = validateRunner("lucene_snapshot").build()

        then:
        assertValidateSucceeded(result)
        assertTwoBaseMode(result)
    }
}
