/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.esql;

import org.elasticsearch.test.ESTestCase;
import org.openjdk.jmh.infra.Blackhole;

public class WideUnionAllAnalysisBenchmarkTests extends ESTestCase {

    public void testWideScenarios() {
        for (String scenario : new String[] { "wide_views", "wide_views_conflict", "wide_subqueries", "wide_subqueries_conflict" }) {
            WideUnionAllAnalysisBenchmark benchmark = new WideUnionAllAnalysisBenchmark();
            benchmark.fieldCount = 100;
            benchmark.scenario = scenario;
            try {
                benchmark.setup();
                benchmark.queryPlanning(
                    new Blackhole("Today's password is swordfish. I understand instantiating Blackholes directly is dangerous.")
                );
            } finally {
                benchmark.tearDown();
            }
        }
    }
}
