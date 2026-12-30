/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Map;

public class GroupedLimitBenchmarkTests extends ESTestCase {
    public void test() {
        GroupedLimitBenchmark.selfTest();
    }

    /**
     * {@code LIMIT 1 BY k} and {@code LIMIT 3 BY k1, k2} over many groups, nothing spilled: with spilling on, the
     * operator holds at its peak what it holds without, and the headroom once it holds the own-state minimum.
     */
    public void testPeaksAtScale() {
        for (String keys : List.of("long", "long_keyword")) {
            List<Page> pages = GroupedLimitBenchmark.peakInput(keys, 50_000, 64);
            try {
                for (int limit : new int[] { 1, 3 }) {
                    Map<String, Long> peaks = GroupedLimitBenchmark.peaks(keys, limit, pages);
                    logger.info("LIMIT {} BY [{}] over 50000 groups, peak bytes per regime: {}", limit, keys, peaks);
                    SpillRegimeHarness.checkPeaks("[" + keys + "] LIMIT " + limit, peaks);
                }
            } finally {
                Releasables.close(pages);
            }
        }
    }

    /**
     * {@code DEDUP} over two columns, which plans as {@code LIMIT 1 BY k1, k2}, at a high cardinality, nothing spilled:
     * the shape where reserving a doubling of the whole table before every page made the operator hold far more than
     * without spilling. With spilling on it holds what it holds without, and the headroom once armed.
     */
    public void testDedupPeaksAtHighCardinality() {
        for (String keys : List.of("long_long", "long_keyword")) {
            List<Page> pages = GroupedLimitBenchmark.peakInput(keys, 1_000_000, 160);
            try {
                Map<String, Long> peaks = GroupedLimitBenchmark.peaks(keys, 1, pages);
                logger.info("LIMIT 1 BY [{}] over 1000000 groups, peak bytes per regime: {}", keys, peaks);
                SpillRegimeHarness.checkPeaks("[" + keys + "] DEDUP", peaks);
            } finally {
                Releasables.close(pages);
            }
        }
    }
}
