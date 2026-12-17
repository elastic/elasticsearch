/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.rule.Rule;
import org.elasticsearch.xpack.esql.rule.RuleExecutor;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * A scan that expands columns ({@link ExternalSourceExec#expandedColumns()}) returns more rows than its files hold, and its
 * {@code <column>.<path>} columns are not columns of the file. Every rule the local physical optimizer registers has to be
 * in exactly one of the sets below, so that a new rule cannot be added without someone deciding what it does to such a
 * scan. A rule that reads the scan's statistics, row counts, limit or filters belongs in {@link #GUARDED} or
 * {@link #SAFE}, with a test of its own for a scan that expands columns. Only that optimizer is classified: only
 * {@link ExternalSourceExec} can hold columns to expand, not the logical relation, so no logical rule sees them, and nothing
 * in production sets them yet.
 */
public class ExpandedColumnsRuleCoverageTests extends ESTestCase {

    /** Rules that check for columns to expand and do less when the scan has any. */
    private static final Set<String> GUARDED = Set.of("PushStatsToExternalSource", "PushFiltersToSource", "InsertExternalFieldExtraction");

    /** Rules that act on a dataset scan and are right for one that expands columns without checking. */
    private static final Set<String> SAFE = Set.of(
        // Every file row gives at least one row, so that many file rows are enough.
        "PushLimitToExternalSource",
        // The hint prunes groups in the aggregation, which sees the rows after the columns are expanded.
        "PushTopNIntoExternalSource",
        // Adds a column and keeps the columns to expand.
        "InjectRowPositionForRecordRef"
    );

    /** Rules that make the scan that expands a column, after every other rule has run on a scan that reads file rows. */
    private static final Set<String> MAKES_THE_EXPANDING_SCAN = Set.of("PushNestedExpandToExternalSource");

    /** Rules that do not act on a dataset scan. */
    private static final Set<String> NOT_ON_A_DATASET_SCAN = Set.of(
        "ReplaceSourceAttributes",
        "PushTopNToSource",
        "PushLimitToSource",
        "PushNestedPredicateToSource",
        "EvaluateNestedPredicateInLucene",
        "PushTsidSampleToSource",
        "PushSampleToSource",
        "ReplaceSampledStatsByExactStats",
        "PushMinMaxStatsToLocalSource",
        "PushStatsToSource",
        "EnableSpatialDistancePushdown",
        "ReplaceSampledStatsBySampleAndStats",
        "ReplaceRoundToWithQueryAndTags",
        "PushCountQueryAndTagsToSource",
        "PushCountByKeywordToSource",
        "PushExpressionsToFieldLoad",
        "LoadNestedFromIndex",
        "ExtractDimensionFieldsAfterAggregation",
        "InsertFieldExtraction",
        "SpatialDocValuesExtraction",
        "SpatialShapeDocValuesExtraction"
    );

    public void testEveryLocalPhysicalRuleIsClassifiedForAScanThatExpandsColumns() {
        LocalPhysicalPlanOptimizer optimizer = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(PlannerSettings.DEFAULTS, new EsqlFlags(true), null, FoldContext.small(), null)
        );
        Set<String> registered = new TreeSet<>();
        for (RuleExecutor.Batch<PhysicalPlan> batch : optimizer.batches()) {
            for (Rule<?, PhysicalPlan> rule : batch.rules()) {
                registered.add(rule.getClass().getSimpleName());
            }
        }

        Set<String> classified = new TreeSet<>();
        for (Set<String> names : List.of(GUARDED, SAFE, MAKES_THE_EXPANDING_SCAN, NOT_ON_A_DATASET_SCAN)) {
            for (String name : names) {
                assertTrue("[" + name + "] is classified twice", classified.add(name));
            }
        }

        Set<String> unclassified = new TreeSet<>(registered);
        unclassified.removeAll(classified);
        assertEquals("decide what each of these rules does to a scan that expands columns, and add it to a set", Set.of(), unclassified);

        Set<String> gone = new TreeSet<>(classified);
        gone.removeAll(registered);
        assertEquals("these rules are no longer registered", Set.of(), gone);
    }
}
