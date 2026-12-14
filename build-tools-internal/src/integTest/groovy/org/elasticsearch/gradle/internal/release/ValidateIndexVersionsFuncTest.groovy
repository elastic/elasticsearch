/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.release

import org.elasticsearch.gradle.internal.transport.AbstractTransportVersionFuncTest

/**
 * Covers the wiring the unit tests cannot: precommit runs the task, and the PR's target branch decides whether it reads main from git.
 * Changelog validation is skipped since it needs a schema file this build does not have.
 */
class ValidateIndexVersionsFuncTest extends AbstractTransportVersionFuncTest {

    def setup() {
        buildFile << """
            apply plugin: 'elasticsearch.release-tools'
        """
        file("server/src/main/java/org/elasticsearch/index/IndexVersions.java") << """
            package org.elasticsearch.index;
            class IndexVersions {
                static final IndexVersion FIRST = def(9_107_0_00, Version.LUCENE_10_5_0);
            }
        """
        file("server/src/main/resources/org/elasticsearch/index/IndexVersions.csv") << "9.1.0,9033000\n"
    }

    def "precommit reads main from git when a PR targets a release branch"() {
        given: "main renamed the index version after 9.6 copied it"
        commitAll("copy-to-9.6")
        execute("git branch 9.6")
        execute("git branch -f main")
        execute("git checkout main")
        def indexVersions = file("server/src/main/java/org/elasticsearch/index/IndexVersions.java")
        indexVersions.text = indexVersions.text.replace("FIRST", "RENAMED")
        commitAll("rename-on-main")
        execute("git checkout test")

        and: "the change adds a patch id that main does not have"
        indexVersions.text = indexVersions.text.replace(
            "def(9_107_0_00, Version.LUCENE_10_5_0);",
            "def(9_107_0_00, Version.LUCENE_10_5_0);\n                static final IndexVersion PATCH = def(9_107_0_01, Version.LUCENE_10_5_0);"
        )

        and: "a remote on GitHub's elastic organization that fetches only 9.6, like CI's clone, and is served by this repository over ssh"
        def ssh = file("fake-ssh")
        ssh.text = "#!/bin/sh\nexec git-upload-pack '${testProjectDir.root}'\n"
        ssh.setExecutable(true)
        execute("git remote add -t 9.6 origin git@github.com:elastic/elasticsearch.git")

        when: "the ssh command is set in the environment, which overrides any GIT_SSH_COMMAND the runner has, and quoted for git's shell"
        // the runner's git config is ignored, since CI's rewrites GitHub's ssh urls to https, which would fetch from GitHub instead
        def emptyGitConfig = file("empty-gitconfig")
        emptyGitConfig.text = ""
        def env = Map.of(
            "BUILDKITE_PULL_REQUEST_BASE_BRANCH", "9.6",
            "GIT_SSH_COMMAND", "'${ssh}'".toString(),
            "GIT_SSH_VARIANT", "simple",
            "GIT_CONFIG_GLOBAL", emptyGitConfig.toString(),
            "GIT_CONFIG_NOSYSTEM", "1",
            "GIT_CONFIG_COUNT", "0"
        )
        def result = gradleRunnerWithEnv(env, ":precommit", "-x", ":validateChangelogs").buildAndFail()

        then:
        result.output.contains("Index version [PATCH (Lucene 10.5.0) = 9_107_0_01] is not on main.")
        // the change leaves FIRST alone, so main's rename need not be backported first
        result.output.contains("FIRST") == false
    }

    def "builds that are not PRs do not read git"() {
        when:
        def result = gradleRunner(":precommit", "-x", ":validateChangelogs").build()

        then:
        result.task(":validateIndexVersions").outcome.toString() == "SUCCESS"
    }
}
