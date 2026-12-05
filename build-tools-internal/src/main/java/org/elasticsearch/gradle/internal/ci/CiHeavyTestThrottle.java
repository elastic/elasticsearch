/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.gradle.api.services.BuildService;
import org.gradle.api.services.BuildServiceParameters;

import java.util.regex.Pattern;

/**
 * Limits test tasks that start Elasticsearch clusters (REST, cluster, spec and BWC tests) in a CI part job, through the
 * {@code maxParallelUsages} of instances of this service. Plain unit test tasks are not limited.
 *
 * <p>Every test JVM (fork) holds one of the build's worker leases ({@code --max-workers}) for as long as it runs. A REST
 * test task defaults to half the workers in forks, so a few long cluster test tasks could hold every lease, and unit
 * tests and Worker API actions (testing conventions, for one) of other projects then waited many minutes for a lease
 * with nothing of theirs running. A limit on the number of such tasks does not prevent that, so where the assignment
 * has a fork budget ({@link CiPartAssignment#forkBudget()}) the limit is on their forks: layer {@code i} of the budget
 * (the service named {@link #layerName(int) layerName(i)}) is used by every such task with at least {@code i} forks, so a
 * task with {@code f} forks takes one usage of each of layers 1 to {@code f}, and the forks held at once never exceed the
 * sum of the layers' capacities. Gradle acquires all of a task's services together before it starts, so the layers
 * cannot deadlock. Without a budget, the single service {@link #FLAT_NAME} limits how many such tasks run at once.
 */
public abstract class CiHeavyTestThrottle implements BuildService<BuildServiceParameters.None> {

    private static final Pattern BWC_TASK_NAME = Pattern.compile("^v(\\d+\\.\\d+\\.\\d+|\\{V\\})#");

    /**
     * Overrides the limit: a positive value limits heavy test tasks by count to that many at once (the fork budget does
     * not apply), and 0 turns every limit off.
     */
    public static final String MAX_PARALLEL_PROPERTY = "tests.ci.maxParallelHeavyTests";

    /** The service that limits heavy test tasks by count, without a fork budget. */
    public static final String FLAT_NAME = "ciHeavyTestThrottle";

    /** The name of layer {@code layer} (1-based) of the fork budget. */
    public static String layerName(int layer) {
        return "ciHeavyTestForks" + layer;
    }

    /**
     * Whether test task {@code taskName} starts a cluster (or, for internal cluster tests, several nodes in-process). BWC
     * test tasks ({@code v<version>#...}, or {@code v{V}#...} in the BWC suite's assignment keys) all start clusters.
     */
    public static boolean isHeavy(String taskName) {
        return BWC_TASK_NAME.matcher(taskName).find()
            || taskName.contains("RestTest")
            || taskName.contains("RestCompatTest")
            || taskName.contains("ClusterTest")
            || taskName.startsWith("csvSpecTests")
            || taskName.equals("integTest")
            || taskName.equals("bcUpgradeTest");
    }

    /** The default limit: half the Gradle workers, the same share {@code TestClustersThrottle} gives cluster nodes. */
    public static int defaultLimit(int maxWorkers) {
        return Math.max(1, maxWorkers / 2);
    }
}
