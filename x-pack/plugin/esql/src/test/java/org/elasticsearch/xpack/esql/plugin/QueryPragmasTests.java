/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.nullValue;

/**
 * Verifies that the time-series target-chunk-rows pragma is read independently from the regular aggregation pragmas,
 * keeping the time-series chunking knob fully decoupled.
 */
public class QueryPragmasTests extends ESTestCase {

    public void testTimeSeriesTargetChunkRowsPragmaOverridesDefault() {
        QueryPragmas pragmas = new QueryPragmas(
            Settings.builder().put(PlannerSettings.TIME_SERIES_TARGET_CHUNK_ROWS.getKey(), 4_096).build()
        );
        assertThat(pragmas.timeSeriesTargetChunkRows(10_000), equalTo(4_096));
    }

    public void testTimeSeriesTargetChunkRowsIsValidPragmaName() {
        assertThat(QueryPragmas.VALID_PRAGMA_NAMES, hasItem(PlannerSettings.TIME_SERIES_TARGET_CHUNK_ROWS.getKey()));
    }

    public void testTimeSeriesTargetChunkRowsPragmaFallsBackToProvidedDefault() {
        QueryPragmas pragmas = new QueryPragmas(Settings.EMPTY);
        int clusterDefault = between(1, 1_000_000);
        assertThat(pragmas.timeSeriesTargetChunkRows(clusterDefault), equalTo(clusterDefault));
    }

    public void testMaxBranchCountPerMergeIsValidPragmaName() {
        assertThat(QueryPragmas.VALID_PRAGMA_NAMES, hasItem(QueryPragmas.MAX_BRANCH_COUNT_PER_MERGE.getKey()));
    }

    public void testMaxBranchCountPerMergePragmaOverridesDefault() {
        int clusterDefault = 8;
        int override = 3;
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.MAX_BRANCH_COUNT_PER_MERGE.getKey(), override).build());
        assertThat(pragmas.maxBranchCountPerMerge(clusterDefault), equalTo(override));
        assertThat(
            pragmas.maxBranchCountPerMergeLimitSource("esql.query.max_branch_count_per_merge"),
            equalTo("[max_branch_count_per_merge] query pragma")
        );
    }

    public void testMaxBranchCountPerMergeFallsBackToClusterDefault() {
        QueryPragmas pragmas = new QueryPragmas(Settings.EMPTY);
        int clusterDefault = between(1, 50);
        assertThat(pragmas.maxBranchCountPerMerge(clusterDefault), equalTo(clusterDefault));
        assertThat(
            pragmas.maxBranchCountPerMergeLimitSource("esql.query.max_branch_count_per_merge"),
            equalTo("[esql.query.max_branch_count_per_merge] cluster setting")
        );
    }

    public void testExternalPagedReducersIsValidPragmaName() {
        assertThat(QueryPragmas.VALID_PRAGMA_NAMES, hasItem(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey()));
        assertThat(new QueryPragmas(Settings.EMPTY).externalPagedReducers(), equalTo(false));
        assertThat(
            new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true).build()).externalPagedReducers(),
            equalTo(org.elasticsearch.Build.current().isSnapshot())
        );
    }

    /** Unset leaves the decision to the cluster, so the accessor tells the two apart. */
    public void testFetchPhasePragma() {
        assertThat(new QueryPragmas(Settings.EMPTY).fetchPhase(), nullValue());
        assertThat(new QueryPragmas(Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), true).build()).fetchPhase(), equalTo(true));
        assertThat(new QueryPragmas(Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), false).build()).fetchPhase(), equalTo(false));
        assertThat(QueryPragmas.VALID_PRAGMA_NAMES, hasItem(QueryPragmas.FETCH_PHASE.getKey()));
    }

    public void testTaskConcurrencyAndParsingParallelismHonorNodeProcessorsWhenUnset() {
        assumeTrue(
            "node.processors=1 must be below host CPU so the fallback is observable",
            EsExecutors.allocatedProcessors(Settings.EMPTY) > 1
        );
        QueryPragmas pragmas = new QueryPragmas(Settings.EMPTY);
        Settings nodeSettings = Settings.builder().put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), 1).build();
        assertThat(pragmas.parsingParallelism(nodeSettings, 1), equalTo(1));
        assertThat(pragmas.taskConcurrency(nodeSettings), equalTo(ThreadPool.searchOrGetThreadPoolSize(1)));
        assertThat(pragmas.taskConcurrency(nodeSettings), equalTo(2));
        assertThat(
            pragmas.taskConcurrency(),
            equalTo(ThreadPool.searchOrGetThreadPoolSize(EsExecutors.allocatedProcessors(Settings.EMPTY)))
        );
        assertThat(pragmas.parsingParallelism(), equalTo(EsExecutors.allocatedProcessors(Settings.EMPTY)));
    }

    public void testTaskConcurrencyExplicitPragmaWinsIndependently() {
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 5).build());
        Settings nodeSettings = Settings.builder().put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), 1).build();
        assertThat(pragmas.taskConcurrency(nodeSettings), equalTo(5));
        assertThat(pragmas.parsingParallelism(nodeSettings, 1), equalTo(1));
    }

    public void testParsingParallelismExplicitPragmaWinsIndependently() {
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.PARSING_PARALLELISM.getKey(), 3).build());
        Settings nodeSettings = Settings.builder().put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), 1).build();
        assertThat(pragmas.parsingParallelism(nodeSettings, 1), equalTo(3));
        assertThat(pragmas.taskConcurrency(nodeSettings), equalTo(2));
    }

    public void testParsingParallelismSharesProcessorsBetweenConcurrentSplits() {
        int processors = EsExecutors.allocatedProcessors(Settings.EMPTY);
        assumeTrue("needs more than one processor for the division to be observable", processors > 1);
        int concurrentSplits = randomIntBetween(2, 2 * processors);
        assertThat(
            new QueryPragmas(Settings.EMPTY).parsingParallelism(Settings.EMPTY, concurrentSplits),
            equalTo(Math.ceilDiv(processors, concurrentSplits))
        );
        assertThat(new QueryPragmas(Settings.EMPTY).parsingParallelism(Settings.EMPTY, 1), equalTo(processors));
        assertThat(new QueryPragmas(Settings.EMPTY).parsingParallelism(Settings.EMPTY, 2 * processors), equalTo(1));
        QueryPragmas explicit = new QueryPragmas(Settings.builder().put(QueryPragmas.PARSING_PARALLELISM.getKey(), 3).build());
        assertThat(explicit.parsingParallelism(Settings.EMPTY, concurrentSplits), equalTo(3));
    }

    public void testExplicitTaskConcurrencyOneIsNotLiftedBySearchFormula() {
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).build());
        Settings nodeSettings = Settings.builder().put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), 1).build();
        assertThat(pragmas.taskConcurrency(nodeSettings), equalTo(1));
    }

    public void testTimeSeriesPragmaIsDecoupledFromRegularAggregationPragmas() {
        // Only the regular pragma is set: it reaches the regular accessor and leaves the time-series one at its default.
        QueryPragmas regularOnly = new QueryPragmas(
            Settings.builder().put(PlannerSettings.PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD.getKey(), 333).build()
        );
        assertThat(regularOnly.partialAggregationEmitKeysThreshold(100_000), equalTo(333));
        assertThat(regularOnly.timeSeriesTargetChunkRows(10_000), equalTo(10_000));

        // Only the time-series pragma is set: it reaches the time-series accessor and leaves the regular one at its default.
        QueryPragmas timeSeriesOnly = new QueryPragmas(
            Settings.builder().put(PlannerSettings.TIME_SERIES_TARGET_CHUNK_ROWS.getKey(), 999).build()
        );
        assertThat(timeSeriesOnly.timeSeriesTargetChunkRows(10_000), equalTo(999));
        assertThat(timeSeriesOnly.partialAggregationEmitKeysThreshold(100_000), equalTo(100_000));
    }
}
