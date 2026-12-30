/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.topn.GroupedTopNOperator.OutputOrdering;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Map;

public class GroupedTopNSpillBenchmarkTests extends ESTestCase {
    public void test() {
        GroupedTopNSpillBenchmark.selfTest();
    }

    /**
     * {@code SORT ... | LIMIT n BY} over many groups, nothing spilled, at every stage: with spilling on, the operator
     * holds at its peak what it holds without, and the headroom once it holds the own-state minimum.
     */
    public void testPeaksAtScale() {
        for (String keys : List.of("long", "long_keyword")) {
            List<Page> pages = GroupedTopNSpillBenchmark.peakInput(keys, 50_000, 64);
            try {
                for (OutputOrdering ordering : OutputOrdering.values()) {
                    for (int topCount : new int[] { 1, 3 }) {
                        Map<String, Long> peaks = GroupedTopNSpillBenchmark.peaks(keys, topCount, ordering, pages);
                        logger.info("[{}] top {} by [{}] over 50000 groups, peak bytes per regime: {}", ordering, topCount, keys, peaks);
                        SpillRegimeHarness.checkPeaks("[" + keys + "] [" + ordering + "] top " + topCount, peaks);
                    }
                }
            } finally {
                Releasables.close(pages);
            }
        }
    }
}
