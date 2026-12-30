/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.ESTestCase.randomFrom;

public final class RemoteClusterTestUtils {
    private RemoteClusterTestUtils() {}

    /**
     * Returns a fresh, mutable list of remote expressions that leave no cluster groups.
     * What will be in the list:
     * . [*:*, -*:*]
     * . [missing*:index]
     * . [-missing*:*]
     * . [missing*:*, -missing*:*]
     * . [missing*:logs-1, -missing*:*]
     * . [missing*:logs*, -missing*:*]
     * If {@code knownClusters} is not empty:
     * . [REMOTE:*, -REMOTE:*]
     * . [REMOTE:logs-1, -REMOTE:*]
     * . [REMOTE:logs*, -REMOTE:*]
     * . [REM*:*, -REM*:*]
     * . [REM*:logs-1, -REM*:*]
     * . [REM*:logs*, -REM*:*]
     * Where REMOTE is a random item from knownClusters and REM is a 3-letter prefix of REMOTE.
     * The assumption is there is no remote named {@code missing}.
     * This excludes the local match-none expression {@code *,-*}, which can retain a local group.
     */
    public static List<String[]> emptyRemoteIndexExpressions(Collection<String> knownClusters) {
        var expressions = allClustersExcludedExpressions(knownClusters);
        String missing = "missing*";
        expressions.add(new String[] { missing + ":index" });
        expressions.add(new String[] { "-" + missing + ":*" });
        addExclusions(expressions, missing);
        return expressions;
    }

    /**
     * Returns a fresh, mutable list of expressions that exclude every selected cluster or project.
     * Unlike CCS, CPS rejects project wildcards that match no project, even in exclusions.
     */
    public static List<String[]> allClustersExcludedExpressions(Collection<String> knownClusters) {
        var expressions = new ArrayList<String[]>();
        expressions.add(new String[] { "*:*", "-*:*" });
        if (knownClusters.isEmpty() == false) {
            String cluster = randomFrom(knownClusters);
            addExclusions(expressions, cluster);
            addExclusions(expressions, cluster.substring(0, Math.min(3, cluster.length())) + "*");
        }
        return expressions;
    }

    private static void addExclusions(List<String[]> expressions, String target) {
        for (String index : List.of("*", "logs-1", "logs*")) {
            expressions.add(new String[] { target + ":" + index, "-" + target + ":*" });
        }
    }
}
