/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.ReplaceSampledStatsBySampleAndStats;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.CarryAggregatedColumnsToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.CarryLoadedColumnsToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.EnableSpatialDistancePushdown;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.EvaluateNestedPredicateInLucene;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.ExtractDimensionFieldsAfterAggregation;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.InjectRowPositionForRecordRef;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.InsertExternalFieldExtraction;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.InsertFieldExtraction;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LateMaterializeLastValues;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LoadNestedFromIndex;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushCountByKeywordToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushCountQueryAndTagsToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushCountToSourcePass;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushEvalToSourcePass;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushExpressionsToFieldLoad;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushFiltersToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushLimitToExternalSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushLimitToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushMinMaxStatsToLocalSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushNestedPredicateToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushResidualToSourcePass;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushSampleToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushStatsToExternalSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushStatsToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushTopNIntoExternalSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushTopNToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushTsidSampleToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.ReplaceRoundToWithQueryAndTags;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.ReplaceSampledStatsByExactStats;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.ReplaceSourceAttributes;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SpatialDocValuesExtraction;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SpatialShapeDocValuesExtraction;
import org.elasticsearch.xpack.esql.plan.PlanJsonLog;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.rule.ParameterizedRuleExecutor;

import java.util.List;

/**
 * Manages field extraction and pushing parts of the query into Lucene. (Query elements that are not pushed into Lucene are executed via
 * the compute engine)
 */
public class LocalPhysicalPlanOptimizer extends ParameterizedRuleExecutor<PhysicalPlan, LocalPhysicalOptimizerContext> {

    protected Logger log = LogManager.getLogger(getClass());

    private final PhysicalVerifier verifier = PhysicalVerifier.LOCAL_INSTANCE;

    private boolean approximationApplied;

    public LocalPhysicalPlanOptimizer(LocalPhysicalOptimizerContext context) {
        super(context);
    }

    public boolean approximationApplied() {
        return approximationApplied;
    }

    public PhysicalPlan localOptimize(PhysicalPlan plan) {
        return verify(execute(plan), plan.output());
    }

    PhysicalPlan verify(PhysicalPlan optimizedPlan, List<Attribute> expectedOutputAttributes) {
        Failures failures = verifier.verify(optimizedPlan, expectedOutputAttributes);
        if (failures.hasFailures()) {
            throw new VerificationException(failures);
        }
        log.debug("Local Physical plan:\n{}", optimizedPlan);
        PlanJsonLog.debug(PlanJsonLog.Stage.LOCAL_PHYSICAL, optimizedPlan);
        return optimizedPlan;
    }

    @Override
    protected List<Batch<PhysicalPlan>> batches() {
        // execute the rules multiple times to improve the chances of things being pushed down
        var pushdown = new Batch<>(
            "Push to ES",
            Limiter.DEFAULT,
            new ReplaceSourceAttributes(),
            new PushTopNToSource(),
            new PushLimitToSource(),
            new PushLimitToExternalSource(),
            new PushNestedPredicateToSource(),
            new EvaluateNestedPredicateInLucene(),
            new PushTsidSampleToSource(),
            new PushFiltersToSource(),
            new PushSampleToSource(),
            new ReplaceSampledStatsByExactStats(),
            new PushMinMaxStatsToLocalSource(),
            new PushStatsToSource(),
            new PushStatsToExternalSource(),
            new PushTopNIntoExternalSource(),
            new EnableSpatialDistancePushdown(),
            new ReplaceSampledStatsBySampleAndStats(() -> approximationApplied = true),
            new PushSampleToSource()
        );

        // execute the SubstituteRoundToWithQueryAndTags rule once after all the other pushdown rules are applied, as this rule generate
        // multiple QueryBuilders according the number of RoundTo points, it should be applied after all the other eligible pushdowns are
        // done, and it should be executed only once.
        var substitutionRules = new Batch<>(
            "Substitute RoundTo with QueryAndTags",
            Limiter.ONCE,
            new ReplaceRoundToWithQueryAndTags(),
            new PushCountQueryAndTagsToSource(),
            new PushCountByKeywordToSource()
        );

        // runs after every pushdown decision has been made, so that moving a filter into the source cannot change which sorts and
        // limits are pushed before it. A limit above the source that now evaluates the filter is pushed into it, so the source stops
        // once enough docs passed, and an ungrouped COUNT(*) above it runs on the count source
        var residualFilter = new Batch<>(
            "Push residual filter to source",
            Limiter.ONCE,
            new PushResidualToSourcePass(),
            new PushEvalToSourcePass(),
            new PushLimitToSource(),
            new PushCountToSourcePass()
        );

        // add the field extraction in just one pass
        // add it at the end after all the other rules have run
        var fieldExtraction = new Batch<>(
            "Field extraction",
            Limiter.ONCE,
            // Before the pushdown, which can then load only the presence of a field that LAST no longer reads per row
            new LateMaterializeLastValues(),
            new PushExpressionsToFieldLoad(), // It's important for this to run after Query and Tags
            new LoadNestedFromIndex(),
            new ExtractDimensionFieldsAfterAggregation(),
            new InsertFieldExtraction(),
            new SpatialDocValuesExtraction(),
            new SpatialShapeDocValuesExtraction(),
            // Runs after PushTopNIntoExternalSource (which lives in the pushdown batch above) so we
            // see the surviving TopN nodes that did not get fully pushed into the source. Inserts
            // an ExternalFieldExtractExec above each remaining TopN whose source supports it.
            // The narrowed source projection ({@code [sortKey, _rowPosition]}) this rule produces
            // is also the precondition the planner's {@code tryBuildNumericTopN} checks before
            // swapping in the specialised {@code NumericTopNOperator}.
            new InsertExternalFieldExtraction(),
            // Sibling injection: when _file.record_ref is referenced on an external source, add the
            // synthetic _rowPosition column so the producer pipeline has the per-record position to
            // render. Idempotent and independent of deferred extraction (no TopN/ColumnExtractorAware
            // preconditions).
            new InjectRowPositionForRecordRef(),
            new CarryLoadedColumnsToSource(),
            new CarryAggregatedColumnsToSource()
        );

        return List.of(pushdown, substitutionRules, residualFilter, fieldExtraction);
    }
}
