/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

public class CiHeavyTestThrottleTests {

    /**
     * The Gradle workers of the agents of the PR part jobs ({@code checkPartN}): {@code .ci/scripts/run-gradle.sh} passes
     * one per physical core when the build runs on a ramdisk, and they are 16-core n4-standard-32 machines.
     */
    private static final int PR_PART_AGENT_MAX_WORKERS = 16;

    /** The Gradle workers of the agents of the BWC part jobs: one per physical core of 8-core n4-standard-16 machines. */
    private static final int BWC_PART_AGENT_MAX_WORKERS = 8;

    /** Suites' config.json (relative to .ci/test-parts) whose heavyTestLimit is checked, to their agents' Gradle workers. */
    private static final Map<String, Integer> SUITE_AGENT_MAX_WORKERS = Map.of(
        "config.json",
        PR_PART_AGENT_MAX_WORKERS,
        "bwc/config.json",
        BWC_PART_AGENT_MAX_WORKERS
    );

    @Test
    public void testTasksThatStartClustersAreHeavy() {
        for (String name : new String[] {
            "javaRestTest",
            "yamlRestTest",
            "yamlRestCompatTest",
            "internalClusterTest",
            "pooledInternalClusterTest",
            "csvSpecTests",
            "csvSpecTestsCurrentToCurrent",
            "workloadIdentityYamlRestTest",
            "integTest",
            "bcUpgradeTest",
            "v9.1.0#bwcTest",
            "v8.19.10#newToOld",
            "v{V}#yamlBwcTest" }) {
            assertThat(name, CiHeavyTestThrottle.isHeavy(name), equalTo(true));
        }
        for (String name : new String[] { "test", "test27", "benchmarkTest", "testAutomatonPatterns", "gcsThirdPartyUnitTest", "v9.1#bwcTest", "verifyTest" }) {
            assertThat(name, CiHeavyTestThrottle.isHeavy(name), equalTo(false));
        }
    }

    @Test
    public void testDefaultLimitIsHalfTheWorkers() {
        assertThat(CiHeavyTestThrottle.defaultLimit(16), equalTo(8));
        assertThat(CiHeavyTestThrottle.defaultLimit(1), equalTo(1));
    }

    /**
     * Without a fork budget the planner models the throttle with a suite's {@code heavyTestLimit}, which has to be the
     * throttle's default limit on the agents of the suite's part jobs. Checked for suites with a fork budget too, which
     * fall back to it when the budget is removed.
     */
    @Test
    public void testConfiguredHeavyTestLimitsMatchTheThrottle() throws IOException {
        Path dir = Path.of(System.getProperty("ci.testParts.dir", "../.ci/test-parts"));
        for (Map.Entry<String, Integer> suite : SUITE_AGENT_MAX_WORKERS.entrySet()) {
            CiPartPlanner.Config config = CiPartPlanner.parseConfig(Files.readString(dir.resolve(suite.getKey())));
            assertThat(suite.getKey(), config.heavyTestLimit(), equalTo(CiHeavyTestThrottle.defaultLimit(suite.getValue())));
        }
    }
}
