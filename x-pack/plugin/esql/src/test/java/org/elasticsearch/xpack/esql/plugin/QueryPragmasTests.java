/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.Build;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Verifies that the time-series target-chunk-rows pragma is read independently from the regular aggregation pragmas,
 * keeping the time-series chunking knob fully decoupled.
 */
public class QueryPragmasTests extends ESTestCase {

    public void testSpillBudgetLeavesTheSettingInChargeByDefault() {
        assertThat(new QueryPragmas(Settings.EMPTY).spillBudget(), equalTo(ByteSizeValue.MINUS_ONE));
        assertThat(new QueryPragmas(Settings.EMPTY).spillMinBytes(), equalTo(ByteSizeValue.MINUS_ONE));
        assertThat(
            new QueryPragmas(Settings.builder().put(QueryPragmas.SPILL_MIN_BYTES.getKey(), "0b").build()).spillMinBytes(),
            equalTo(ByteSizeValue.ZERO)
        );
        assertThat(
            new QueryPragmas(Settings.builder().put(QueryPragmas.SPILL_BUDGET.getKey(), "4mb").build()).spillBudget(),
            equalTo(ByteSizeValue.ofMb(4))
        );
    }

    public void testStatusIntervalAtMostDefault() {
        assertThat(new QueryPragmas(Settings.EMPTY).statusInterval(), equalTo(Driver.DEFAULT_STATUS_INTERVAL));
        assertThat(pragmas("status_interval", "1h").statusInterval(), equalTo(TimeValue.timeValueHours(1)));
        assertThat(
            pragmas("status_interval", "1h").withStatusIntervalAtMostDefault().statusInterval(),
            equalTo(Driver.DEFAULT_STATUS_INTERVAL)
        );
        QueryPragmas shorter = pragmas("status_interval", "100ms");
        assertSame(shorter, shorter.withStatusIntervalAtMostDefault());
    }

    public void testStatusIntervalAtMostDefaultKeepsTheOtherPragmas() {
        QueryPragmas clamped = new QueryPragmas(Settings.builder().put("status_interval", "1h").put("page_size", 7).build())
            .withStatusIntervalAtMostDefault();
        assertThat(clamped.pageSize(), equalTo(7));
    }

    private static QueryPragmas pragmas(String name, String value) {
        return new QueryPragmas(Settings.builder().put(name, value).build());
    }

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
        assertThat(new QueryPragmas(Settings.EMPTY).externalPagedReducers(), equalTo(true));
        assertThat(
            new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), false).build()).externalPagedReducers(),
            equalTo(false)
        );
        assertThat(
            new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true).build()).externalPagedReducers(),
            equalTo(true)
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
        assertThat(pragmas.parsingParallelism(nodeSettings), equalTo(1));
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
        assertThat(pragmas.parsingParallelism(nodeSettings), equalTo(1));
    }

    public void testParsingParallelismExplicitPragmaWinsIndependently() {
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.PARSING_PARALLELISM.getKey(), 3).build());
        Settings nodeSettings = Settings.builder().put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), 1).build();
        assertThat(pragmas.parsingParallelism(nodeSettings), equalTo(3));
        assertThat(pragmas.taskConcurrency(nodeSettings), equalTo(2));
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

    public void testAggregationBlockHashRunCombineEnabledPragma() {
        String key = PlannerSettings.AGG_BLOCK_HASH_RUN_COMBINE_ENABLED.getKey();
        QueryPragmas unset = new QueryPragmas(Settings.EMPTY);
        assertThat(unset.aggregationBlockHashRunCombineEnabled(true), equalTo(true));
        assertThat(unset.aggregationBlockHashRunCombineEnabled(false), equalTo(false));

        QueryPragmas overrideFalse = new QueryPragmas(Settings.builder().put(key, false).build());
        QueryPragmas overrideTrue = new QueryPragmas(Settings.builder().put(key, true).build());
        if (Build.current().isSnapshot()) {
            assertThat(QueryPragmas.VALID_PRAGMA_NAMES, hasItem(key));
            assertThat(overrideFalse.aggregationBlockHashRunCombineEnabled(true), equalTo(false));
            assertThat(overrideTrue.aggregationBlockHashRunCombineEnabled(false), equalTo(true));
        } else {
            assertThat(QueryPragmas.VALID_PRAGMA_NAMES, not(hasItem(key)));
            assertThat(overrideFalse.aggregationBlockHashRunCombineEnabled(true), equalTo(true));
            assertThat(overrideTrue.aggregationBlockHashRunCombineEnabled(false), equalTo(false));
        }
    }
}
