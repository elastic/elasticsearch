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
     * This excludes the local match-none expression {@code *,-*}, which can retain a local group.
     */
    public static List<String[]> emptyRemoteIndexExpressions(Collection<String> knownClusters) {
        String missing = "missing*";
        var expressions = new ArrayList<String[]>();
        expressions.add(new String[] { missing + ":index" });
        expressions.add(new String[] { "-" + missing + ":*" });
        expressions.add(new String[] { "*:*", "-*:*" });

        var targets = new ArrayList<>(List.of(missing));
        if (knownClusters.isEmpty() == false) {
            String cluster = randomFrom(knownClusters);
            targets.add(cluster);
            targets.add(cluster.substring(0, Math.min(3, cluster.length())) + "*");
        }
        for (String target : targets) {
            for (String index : List.of("*", "logs-1", "logs*")) {
                expressions.add(new String[] { target + ":" + index, "-" + target + ":*" });
            }
        }
        return expressions;
    }
}
