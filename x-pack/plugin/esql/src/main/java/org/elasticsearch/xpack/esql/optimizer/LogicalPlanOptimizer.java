/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.optimizer.rules.PruneInlineJoinOnEmptyRightSide;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.AddTopNPreFilterToAggregate;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.AlignMergeBranches;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.BooleanFunctionEqualsElimination;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.BooleanSimplification;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.CombineBinaryComparisons;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.CombineDisjunctions;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.CombineEvals;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.CombineLimitTopN;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.CombineProjections;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ConstantFolding;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.DeduplicateAggs;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ExtractAggregateCommonFilter;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ExtractOnDataNodes;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.FoldNull;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.HoistOnDataNodes;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.HoistOrderByBeforeInlineJoin;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.HoistProjects;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.HoistRemoteEnrichLimit;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.HoistRemoteEnrichTopN;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.InsertEmptyBucketsAfterAggregate;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.LiteralsOnTheRight;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.MaterializeRelationClassAndName;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PartiallyFoldCase;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PostponeInjectiveConversionAboveAggregate;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PropagateEmptyRelation;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PropagateEquals;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PropagateEvalFoldables;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PropagateInlineEvals;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PropagateNullable;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneColumns;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneConstantSortKeysFromOrderBy;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneEmptyAggregates;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneEmptyMergeBranches;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneFilters;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneLiteralsInChangePointBy;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneLiteralsInLimitBy;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneRedundantAggregateGroupings;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneRedundantOrderBy;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneRedundantSortClauses;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneRedundantTopN;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneUnusedIndexMode;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushAggregateThroughUnionAll;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushCollectionReadsIntoMerges;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownAndCombineFilters;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownAndCombineLimitBy;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownAndCombineLimits;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownAndCombineOrderBy;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownAndCombineSample;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownCompoundOutputEval;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownConjunctionsToKnnPrefilters;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownEnrich;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownEval;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownFilterAndLimitIntoUnionAll;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownFilterIntoInlineJoinAggregate;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownFiltersIntoFork;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownInferencePlan;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownLimitAndOrderByIntoMergePlan;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownRegexExtract;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushLimitIntoEqlRelation;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushLimitToKnn;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.RemoveStatsOverride;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReorderLimitProjectAndOrderBy;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceAggregateAggExpressionWithEval;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceAggregateNestedExpressionWithEval;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceAliasingEvalWithProject;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceChangePointByExpressionWithEval;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceCountFieldWithCountStar;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceDeferredRegex;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceLimitAndSortAsTopN;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceLimitByExpressionWithEval;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceOrderByExpressionWithEval;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceRegexMatch;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceRowAsLocalRelation;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceSparklineAggregate;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceStatsFilteredOrNullAggWithEval;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceStringCasingWithInsensitiveEquals;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceSubqueryJoinWithHashJoin;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceTrivialTypeConversions;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceTsInfoWithMetricsInfo;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.RewriteDateFunctionComparisons;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.RewriteSumOfExpressionPlusConstant;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.RewriteUngroupedCountDistinctExact;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.RewriteUngroupedMvCountValues;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SearchExpandedChildrenByMappedName;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SelectSlicesFromFilter;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SetAsOptimized;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SimplifyComparisonsArithmetics;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SkipQueryOnEmptyMappings;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SkipQueryOnLimitZero;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SplitInWithFoldableValue;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteApproximationPlan;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteFillNull;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteFilteredExpression;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteSurrogateAggregations;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteSurrogateExpressions;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteSurrogatePlans;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteTransportVersionAwareExpressions;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.UseSinglePassTimeSeriesAggregate;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.WarnLostSortOrder;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.WarnUnfillableFillNull;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.local.PruneLeftJoinOnNullMatchingField;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanHolder;
import org.elasticsearch.xpack.esql.rule.ParameterizedRuleExecutor;
import org.elasticsearch.xpack.esql.rule.RuleExecutor;

import java.util.List;

/**
 * <p>This class is part of the planner</p>
 * <p>Global optimizations based strictly on the structure of the query (i.e. not factoring in information about the backing indices).
 * The bulk of query transformations happen in this step. </p>
 *
 * <p>Global optimizations based strictly on the structure of the query (i.e. not factoring in information about the backing indices).  The
 * bulk of query transformations happen in this step. This has three important sub-phases:</p>
 * <ul>
 *     <li>The {@link LogicalPlanOptimizer#substitutions()} phase rewrites things to expand out shorthand in the syntax.  For example,
 *     a nested expression embedded in a stats gets replaced with an eval followed by a stats, followed by another eval.  This phase
 *     also applies surrogates, such as replacing an average with a sum divided by a count.</li>
 *     <li>{@link LogicalPlanOptimizer#operators()} (NB: The word "operator" is extremely overloaded and referrers to many different
 *     things.) transform the tree in various different ways.  This includes folding (i.e. computing constant expressions at parse
 *     time), combining expressions, dropping redundant clauses, and some normalization such as putting literals on the right whenever
 *     possible.  These rules are run in a loop until none of the rules make any changes to the plan (there is also a safety shut off
 *     after many iterations, although hitting that is considered a bug)</li>
 *     <li>{@link LogicalPlanOptimizer#cleanup()}  Which can replace sorts+limit with a TopN</li>
 * </ul>
 *
 * <p>Note that the {@link LogicalPlanOptimizer#operators()} and {@link LogicalPlanOptimizer#cleanup()} steps are reapplied
 * at the {@link LocalLogicalPlanOptimizer} layer.</p>
 */
public class LogicalPlanOptimizer extends ParameterizedRuleExecutor<LogicalPlan, LogicalOptimizerContext> {

    /** Once the filters are pushed through the renames, see {@link SearchExpandedChildrenByMappedName}. */
    private static final Batch<LogicalPlan> SEARCH_EXPANDED_CHILDREN_BY_MAPPED_NAME = new Batch<>(
        "Search Expanded Children By Mapped Name",
        Limiter.ONCE,
        new SearchExpandedChildrenByMappedName()
    );

    private static final List<RuleExecutor.Batch<LogicalPlan>> RULES = List.of(
        substitutions(),
        // Each read of the nested documents of a merge's rows moves into the branches before operators() runs, so no command it
        // adds, such as the LIMIT it copies below an expansion, comes between a read and the merge. operators() runs the rule again
        // for a read that moves only once other rules have moved the commands below it, as a filter moves below a LOOKUP JOIN.
        new Batch<>("Push Collection Reads Into Merges", new PushCollectionReadsIntoMerges()),
        operators(),
        new Batch<>("Push Filters Into Inline Stats", Limiter.ONCE, new PushDownFilterIntoInlineJoinAggregate()),
        // After operators() has pushed the filters down to the relations, and before the relations are wrapped below.
        selectSlices(),
        // After operators() has converged, so the UnionAll pushdowns gated on PushDownUtils.isLeafUnionAll
        // see the plain relation shape. This rule replaces a relation with Project > Eval > relation, and
        // that Eval stops the gate matching, which would switch those pushdowns off for the rest of a batch.
        new Batch<>(
            "Materialize Relation Columns",
            Limiter.ONCE,
            new MaterializeRelationClassAndName(),
            // The rule emits a Project restoring the relation's output shape, which sits under whatever
            // projection the query already had. operators() has converged by now, so combine them here.
            new CombineProjections()
        ),
        new Batch<>("Skip Compute", new SkipQueryOnLimitZero(), new AddTopNPreFilterToAggregate()),
        new Batch<>("Single Pass Time Series", Limiter.ONCE, new UseSinglePassTimeSeriesAggregate()),
        cleanup(),
        warnings(),
        SEARCH_EXPANDED_CHILDREN_BY_MAPPED_NAME,
        // After every other rule, which treat the subquery of a JOIN as a query of its own.
        new Batch<>("Replace Subquery Joins", Limiter.ONCE, new ReplaceSubqueryJoinWithHashJoin()),
        // After the columns are pruned, and before the fetch phase, so the fetch doesn't load what these functions read.
        new Batch<>("Hoist Functions To The Data Nodes", Limiter.ONCE, new ExtractOnDataNodes(), new HoistOnDataNodes()),
        // Last, so no other rule meets a Fetch, and the plan already has the cut and the commands the mapper splits it at.
        new Batch<>("Plan Fetch", Limiter.ONCE, new PlanFetch()),
        new Batch<>("Set as Optimized", Limiter.ONCE, new SetAsOptimized())
    );

    private static final Batch<LogicalPlan> POST_SUBSTITUTION_FILTER_PUSHDOWN = new Batch<>(
        "Post Substitution Filter Pushdown",
        PushDownAndCombineFilters.postSubstitution()
    );

    private static final List<Batch<LogicalPlan>> POST_SUBSTITUTION_BATCHES = List.of(
        POST_SUBSTITUTION_FILTER_PUSHDOWN,
        // The pushdown can carry a search through a rename again. On a search it already renamed, it changes nothing.
        SEARCH_EXPANDED_CHILDREN_BY_MAPPED_NAME,
        new Batch<>("Set as Optimized", Limiter.ONCE, new SetAsOptimized())
    );

    private final LogicalVerifier verifier = LogicalVerifier.INSTANCE;

    public LogicalPlanOptimizer(LogicalOptimizerContext optimizerContext) {
        super(optimizerContext);
    }

    public LogicalPlan optimize(LogicalPlan verified) {
        var optimized = execute(verified);

        Failures failures = verifier.verify(
            optimized,
            verified.output(),
            context().configuration().pragmas(),
            context().flags(),
            context().minimumVersion()
        );
        if (failures.hasFailures()) {
            throw new VerificationException(failures);
        }
        optimized.setOptimized();
        return optimized;
    }

    /**
     * Runs only {@link #substitutions()} on {@code plan}. {@code DESCRIBE} uses it to list the columns that
     * approximation adds.
     */
    public static LogicalPlan substitute(LogicalPlan plan, LogicalOptimizerContext optimizerContext) {
        var executor = new ParameterizedRuleExecutor<LogicalPlan, LogicalOptimizerContext>(optimizerContext) {
            @Override
            protected List<Batch<LogicalPlan>> batches() {
                return List.of(substitutions());
            }

            LogicalPlan run(LogicalPlan input) {
                return execute(input);
            }
        };
        return executor.run(plan);
    }

    /**
     * Runs {@link #postSubstitutionFilterPushdown()} once on a completed, substitution-affected plan
     * (with no remaining {@link SubPlanHolder} or {@link StubRelation} nodes), marks the rewritten tree
     * optimized, and verifies plan consistency plus output arity, ordered attribute IDs, and data types.
     */
    public static LogicalPlan optimizePostSubstitution(LogicalPlan plan, LogicalOptimizerContext optimizerContext) {
        if (plan.anyMatch(p -> p instanceof SubPlanHolder || p instanceof StubRelation)) {
            throw new IllegalStateException("Expected completed plan without unresolved sub-plan holders or stubs");
        }
        var executor = new ParameterizedRuleExecutor<LogicalPlan, LogicalOptimizerContext>(optimizerContext) {
            @Override
            protected List<Batch<LogicalPlan>> batches() {
                return POST_SUBSTITUTION_BATCHES;
            }

            LogicalPlan run(LogicalPlan input) {
                return execute(input);
            }
        };
        var optimized = executor.run(plan);
        verifyPostSubstitution(plan.output(), optimized, optimizerContext);
        return optimized;
    }

    private static void verifyPostSubstitution(
        List<Attribute> expectedOutput,
        LogicalPlan after,
        LogicalOptimizerContext optimizerContext
    ) {
        Failures failures = LogicalVerifier.INSTANCE.verify(
            after,
            expectedOutput,
            optimizerContext.configuration().pragmas(),
            optimizerContext.flags(),
            optimizerContext.minimumVersion()
        );
        List<Attribute> actualOutput = after.output();
        if (expectedOutput.size() != actualOutput.size()) {
            failures.add(Failure.fail(after, "Output arity changed from [{}] to [{}]", expectedOutput.size(), actualOutput.size()));
        } else {
            for (int i = 0; i < expectedOutput.size(); i++) {
                Attribute e = expectedOutput.get(i);
                Attribute a = actualOutput.get(i);
                if (e.id().equals(a.id()) == false || e.dataType() != a.dataType()) {
                    failures.add(
                        Failure.fail(
                            after,
                            "Output attribute [{}] changed from [{}#{} ({})] to [{}#{} ({})]",
                            i,
                            e.name(),
                            e.id(),
                            e.dataType(),
                            a.name(),
                            a.id(),
                            a.dataType()
                        )
                    );
                }
            }
        }
        if (failures.hasFailures()) {
            throw new VerificationException(failures);
        }
    }

    @Override
    protected List<Batch<LogicalPlan>> batches() {
        return RULES;
    }

    /**
     * Post-substitution filter pushdown batch for completed plans whose sub-plan substitutions
     * introduced filters (e.g. from {@code SemiJoin}/{@code AntiJoin}) or converted an ungrouped
     * {@code InlineJoin} to an {@code Eval}. Runs to fixed point across substitution-exposed paths
     * without descending into untouched already-optimized subtrees.
     */
    public static Batch<LogicalPlan> postSubstitutionFilterPushdown() {
        return POST_SUBSTITUTION_FILTER_PUSHDOWN;
    }

    protected static Batch<LogicalPlan> substitutions() {
        return new Batch<>(
            "Substitutions",
            Limiter.ONCE,
            // Must run first: every other optimizer rule expects merge branches to line up with the merge's output.
            new AlignMergeBranches(),
            new WarnUnfillableFillNull(),
            new SubstituteFillNull(),
            new SubstituteSurrogatePlans(),
            // Translate filtered expressions into aggregate with filters - can't use surrogate expressions because it was
            // retrofitted for constant folding - this needs to be fixed.
            // Needs to occur before ReplaceAggregateAggExpressionWithEval, which will update the functions, losing the filter.
            new SubstituteFilteredExpression(),
            new RemoveStatsOverride(),
            new PruneUnusedIndexMode(),
            // Must run before ReplaceAggregateNestedExpressionWithEval, which extracts
            // SUM(field + c) into a pre-agg EVAL and hides the pattern from this rule.
            new RewriteSumOfExpressionPlusConstant(),
            // first extract nested expressions inside aggs
            new ReplaceAggregateNestedExpressionWithEval(false, false),
            // then extract nested aggs top-level
            new ReplaceAggregateAggExpressionWithEval(),
            // rewrite ungrouped MV_COUNT(VALUES(x)) to two-stage STATS BY x | STATS COUNT(x)
            new RewriteUngroupedMvCountValues(),
            // rewrite ungrouped single-agg COUNT_DISTINCT_EXACT(x) to two-stage Filter(x IS NOT NULL) | STATS BY x | STATS COUNT(x)
            new RewriteUngroupedCountDistinctExact(),
            // lastly replace surrogate functions
            new SubstituteSurrogateAggregations(),
            // re-executing the next two rules is a relic of when time series aggregates were translated after surrogate substitution
            // removing this would fail in ccs scenarios where the remote cluster is on an older version (caught by bwc tests)
            new SubstituteSurrogateAggregations(),
            new ReplaceAggregateNestedExpressionWithEval(false, true),
            // this one needs to be placed before ReplaceAliasingEvalWithProject, so that any potential aliasing eval (eval x = y)
            // is not replaced with a Project before the eval to be copied on the left hand side of an InlineJoin
            new PropagateInlineEvals(),
            new ReplaceSparklineAggregate(),
            new ReplaceRegexMatch(),
            new ReplaceTrivialTypeConversions(),
            new ReplaceAliasingEvalWithProject(),
            new SkipQueryOnEmptyMappings(),
            new SubstituteSurrogateExpressions(),
            new InsertEmptyBucketsAfterAggregate(),
            new SubstituteTransportVersionAwareExpressions(),
            // check for a trivial conversion introduced by a surrogate
            new ReplaceTrivialTypeConversions(),
            new ReplaceOrderByExpressionWithEval(),
            new ReplaceLimitByExpressionWithEval(),
            new ReplaceChangePointByExpressionWithEval(),
            // new NormalizeAggregate(), - waits on https://github.com/elastic/elasticsearch/issues/100634
            new SubstituteApproximationPlan()
        );
    }

    protected static Batch<LogicalPlan> selectSlices() {
        return new Batch<>("Select Slices", Limiter.ONCE, new SelectSlicesFromFilter());
    }

    protected static Batch<LogicalPlan> operators() {
        return new Batch<>(
            "Operator Optimization",
            // Before any other rule moves a command past a read of the nested documents of a merge's rows: it moves the read into
            // the branches, past the commands between it and the merge.
            new PushCollectionReadsIntoMerges(),
            new HoistRemoteEnrichLimit(),
            new CombineProjections(),
            new CombineEvals(),
            new PropagateEmptyRelation(),
            new FoldNull(),
            new SplitInWithFoldableValue(),
            new PropagateEvalFoldables(),
            new ConstantFolding(),
            new ReplaceDeferredRegex(),
            new PruneRedundantAggregateGroupings(),
            new PostponeInjectiveConversionAboveAggregate(),
            new ReplaceTsInfoWithMetricsInfo(),
            /* Then deduplicate aggregations
               We need this after the constant folding
               because we could have expressions like
                    count_distinct(_, 9 + 1)
                    count_distinct(_, 10)
               which are semantically identical
             */
            new DeduplicateAggs(),
            new PartiallyFoldCase(),
            // boolean
            new BooleanSimplification(),
            new LiteralsOnTheRight(),
            // invert DATE_TRUNC / monotonic DATE_EXTRACT so later rules see field-vs-literal inequalities
            new RewriteDateFunctionComparisons(),
            // needs to occur before BinaryComparison combinations (see class)
            new PropagateEquals(),
            new PropagateNullable(),
            new BooleanFunctionEqualsElimination(),
            new CombineBinaryComparisons(),
            new CombineDisjunctions(),
            // TODO: bifunction can now (since we now have just one data types set) be pushed into the rule
            new SimplifyComparisonsArithmetics(DataType::areCompatible),
            new ReplaceStringCasingWithInsensitiveEquals(),
            new ReplaceStatsFilteredOrNullAggWithEval(),
            new ExtractAggregateCommonFilter(),
            // after the filters of the aggregates are extracted into a filter below the aggregation
            new ReplaceCountFieldWithCountStar(),
            // prune/elimination
            new PruneFilters(),
            new PruneColumns(),
            new PruneConstantSortKeysFromOrderBy(),
            new PruneLiteralsInLimitBy(),
            new PruneLiteralsInChangePointBy(),
            new PushDownAndCombineLimits(),
            new PushDownAndCombineLimitBy(),
            new PushLimitToKnn(),
            new PushLimitIntoEqlRelation(),
            new PushDownAndCombineFilters(),
            new PushDownConjunctionsToKnnPrefilters(),
            new PushDownAndCombineSample(),
            new PushDownInferencePlan(),
            new PushDownEval(),
            new PushDownRegexExtract(),
            new PushDownCompoundOutputEval(),
            new PushDownEnrich(),
            new HoistProjects(),
            new PushDownAndCombineOrderBy(),
            new PushDownFilterAndLimitIntoUnionAll(),
            new PushAggregateThroughUnionAll(),
            new PushDownLimitAndOrderByIntoMergePlan(),
            new PushDownFiltersIntoFork(),
            new PruneRedundantOrderBy(),
            new PruneRedundantSortClauses(),
            new PruneLeftJoinOnNullMatchingField(),
            new PruneInlineJoinOnEmptyRightSide(),
            new HoistOrderByBeforeInlineJoin(),
            new PruneEmptyAggregates(),
            new PruneEmptyMergeBranches()
        );
    }

    protected static Batch<LogicalPlan> cleanup() {
        return new Batch<>(
            "Clean Up",
            new ReplaceLimitAndSortAsTopN(),
            new PruneRedundantTopN(),
            new HoistRemoteEnrichTopN(),
            new ReplaceRowAsLocalRelation(),
            new CombineLimitTopN(),
            new ReorderLimitProjectAndOrderBy()
        );
    }

    protected static Batch<LogicalPlan> warnings() {
        return new Batch<>("Warn On Plan Structure", Limiter.ONCE, new WarnLostSortOrder());
    }
}
