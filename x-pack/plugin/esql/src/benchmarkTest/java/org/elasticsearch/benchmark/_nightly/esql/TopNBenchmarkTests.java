/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.elasticsearch.test.ESTestCase;

public class TopNBenchmarkTests extends ESTestCase {
    public void test() {
        TopNBenchmark.selfTest();
        // Run outside TopNBenchmark.<clinit> so worker threads cannot block on class initialization.
        TopNBenchmark.runSharedGlobalTopK(2, "monotonic", 8);
        TopNBenchmark.runSharedGlobalTopK(2, "random", 8);
    }
}
