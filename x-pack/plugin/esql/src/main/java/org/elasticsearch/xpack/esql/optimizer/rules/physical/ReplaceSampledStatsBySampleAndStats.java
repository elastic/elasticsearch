/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical;

import org.elasticsearch.compute.aggregation.IntermediateStateDesc;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.approximation.ApproximationPlan;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.Foldables;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountApproximate;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.TsidHash;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.IsSampled;
import org.elasticsearch.xpack.esql.plan.physical.LeafExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.SampleExec;
import org.elasticsearch.xpack.esql.plan.physical.SampledAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.SampledTimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;
import org.elasticsearch.xpack.esql.planner.AggregateMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * If the original aggregate wrapped by the sampled aggregate cannot be
 * pushed down to Lucene (which would execute exact and fast), sampling
 * should be used to speed up the aggregation.
 * <p>
 * In that case, this rule replaces the sampled aggregate by a regular
 * aggregate on top of a sample, with intermediate state corrections
 * for sample-corrected aggregates (COUNT, SUM). The plan:
 * <pre>
 * {@code FROM data | commands | SAMPLED_STATS[prob] aggs}
 * </pre>
 * is transformed into:
 * <pre>
 * {@code FROM data | SAMPLE prob | commands | STATS aggs | EVAL sample_correction[prob]}
 * </pre>
 * For time-series aggregates, this works slightly differently. A time-series
 * aggregate consists of two chained aggregations: an inner aggregation per
 * time series, and an outer aggregation over the time series, e.g.
 * <pre>
 * {@code TS data | SAMPLED_TS_STATS[prob_points] ts_aggs | SAMPLED_STATS[prob_series, seed] aggs}
 * </pre>
 * The first aggregation ({@link SampledTimeSeriesAggregateExec}) samples the
 * points of the time series with probability {@code prob_points}, and corrects
 * for that. The rows of the second aggregation ({@link SampledAggregateExec})
 * are whole time series. They are sampled with probability {@code prob_series}
 * by adding a filter on hashed {@code _tsid}, and a second sample correction is
 * applied. Therefore, the time-series-aggregation plan is transformed to:
 * <pre>
 * {@code TS data
 *  | SAMPLE prob_points
 *  | WHERE TSID_HASH(_tsid, seed) < prob_series
 *  | TS_STATS ts_aggs
 *  | EVAL sample_correction[prob_points]
 *  | STATS aggs
 *  | EVAL sample_correction[prob_series]
 * }
 * </pre>
 */
public class ReplaceSampledStatsBySampleAndStats extends PhysicalOptimizerRules.OptimizerRule<AggregateExec> {

    private final Runnable registerApproximatedApplied;

    public ReplaceSampledStatsBySampleAndStats(Runnable registerApproximatedApplied) {
        this.registerApproximatedApplied = registerApproximatedApplied;
    }

    /**
     * Replaces a sampled aggregate by sampling, a regular aggregate, and sample correction.
     */
    @Override
    protected PhysicalPlan rule(AggregateExec plan) {
        if (plan instanceof IsSampled == false) {
            return plan;
        }
        IsSampled sampled = (IsSampled) plan;

        // Partial input is already corrected for sampling.
        if (plan.getMode().isInputPartial()) {
            return sampled.withoutSampling();
        }

        assert (double) Foldables.literalValueOf(sampled.sampleProbability()) < 1.0;

        registerApproximatedApplied.run();

        PhysicalPlan child = addSample(plan.child(), sampled.sampleProbability(), sampled.seed(), null);
        AggregateExec aggregate = sampled.withoutSampling().replaceChild(child);

        List<Alias> sampleCorrections = new ArrayList<>();
        PhysicalPlan result;
        switch (plan.getMode()) {
            case INITIAL:
                // In initial mode: correct the intermediate attributes for sampling.
                result = aggregate.withIntermediateAttributes(correctIntermediateAttributes(plan, sampleCorrections));
                break;
            case SINGLE:
                // In single mode: correct the final aggregates for sampling.
                result = aggregate.withAggregates(correctAggregates(plan, sampleCorrections));
                break;
            case INTERMEDIATE, FINAL:
                // fall through
            case null:
                throw new IllegalStateException("Unexpected aggregator mode: " + plan.getMode());
        }

        if (sampleCorrections.isEmpty() == false) {
            result = new ProjectExec(Source.EMPTY, new EvalExec(Source.EMPTY, result, sampleCorrections), plan.output());
        }
        return result;
    }

    /**
     * Adds sampling in the appropriate place in the plan:
     * <ul>
     *     <li> {@code WHERE TSID_HASH(_tsid, seed) < prob} to sample whole time series,
     *          when there is a time-series aggregate between the sampled aggregate and the source;
     *     <li> {@code SAMPLE prob} to sample rows otherwise.
     * </ul>
     *
     * @param plan the plan to add sampling to
     * @param sampleProbability the probability to sample rows or whole time series with
     * @param seed the seed of {@code TSID_HASH} to sample time series with
     * @param tsid the {@code _tsid} to sample time series by, or {@code null} to sample rows
     */
    private PhysicalPlan addSample(PhysicalPlan plan, Expression sampleProbability, long seed, @Nullable Attribute tsid) {
        return switch (plan) {
            case TimeSeriesAggregateExec tsAgg -> {
                // The data node phase of a time-series aggregate samples the same time series as its coordinator phase.
                assert tsid == null || tsid.equals(tsAgg.tsid()) : "time-series aggregate phases that sample different time series";
                yield tsAgg.replaceChild(addSample(tsAgg.child(), sampleProbability, seed, tsAgg.tsid()));
            }
            case FragmentExec fragment -> fragment.withFragment(addSample(fragment.fragment(), sampleProbability, seed, tsid));
            // For join: add sampling to the left branch, which is the larger index.
            case LookupJoinExec lookupJoin -> lookupJoin.replaceChildren(
                addSample(lookupJoin.left(), sampleProbability, seed, tsid),
                lookupJoin.right()
            );
            // For MergeExec: add sampling in every branch.
            case MergeExec merge -> merge.replaceChildren(
                merge.children().stream().map(child -> addSample(child, sampleProbability, seed, tsid)).toList()
            );
            case UnaryExec unary -> unary.replaceChild(addSample(unary.child(), sampleProbability, seed, tsid));
            case LeafExec leaf -> tsid != null
                ? new FilterExec(Source.EMPTY, leaf, tsidSample(tsid, sampleProbability, seed))
                : new SampleExec(Source.EMPTY, leaf, sampleProbability);
            default -> throw new IllegalStateException("Unexpected plan: " + plan.getClass());
        };
    }

    /**
     * Adds sampling in the appropriate place in the plan,
     * see {@link #addSample(PhysicalPlan, Expression, long, Attribute)}.
     */
    private LogicalPlan addSample(LogicalPlan plan, Expression sampleProbability, long seed, @Nullable Attribute tsid) {
        return switch (plan) {
            case TimeSeriesAggregate tsAgg -> {
                // The data node phase of a time-series aggregate samples the same time series as its coordinator phase.
                assert tsid == null || tsid.equals(tsAgg.tsid()) : "time-series aggregate phases that sample different time series";
                yield tsAgg.replaceChild(addSample(tsAgg.child(), sampleProbability, seed, tsAgg.tsid()));
            }
            // For join: add sampling to the left branch, which is the larger index.
            case Join join -> join.replaceLeft(addSample(join.left(), sampleProbability, seed, tsid));
            case UnaryPlan unary -> unary.replaceChild(addSample(unary.child(), sampleProbability, seed, tsid));
            case LeafPlan leaf -> tsid != null
                ? new Filter(Source.EMPTY, leaf, tsidSample(tsid, sampleProbability, seed))
                : new Sample(Source.EMPTY, sampleProbability, leaf);
            default -> throw new IllegalStateException("Unexpected plan: " + plan.getClass());
        };
    }

    /**
     * Returns the filter condition to sample (full) time series with the given probability.
     */
    private static Expression tsidSample(Attribute tsid, Expression sampleProbability, long seed) {
        return new LessThan(Source.EMPTY, new TsidHash(Source.EMPTY, tsid, Literal.fromLong(Source.EMPTY, seed)), sampleProbability);
    }

    /**
     * Returns (new) uncorrected intermediate attributes, and collects the
     * sample correction expressions that need to be applied in {@code sampleCorrections}.
     */
    private List<Attribute> correctIntermediateAttributes(AggregateExec plan, List<Alias> sampleCorrections) {
        List<Attribute> intermediateAttributes = new ArrayList<>();

        assert plan instanceof IsSampled : "the rule only corrects sampled aggregates";
        Expression sampleProbability = ((IsSampled) plan).sampleProbability();
        Expression bucketSampleProbability = new Div(
            Source.EMPTY,
            sampleProbability,
            Literal.integer(Source.EMPTY, ApproximationPlan.BUCKET_COUNT)
        );

        // Only an approximated aggregate has bucket aggregates. A sampled time-series aggregate has just original ones.
        List<Attribute> originalIntermediateAttributes = plan instanceof SampledAggregateExec sampledAggregate
            ? sampledAggregate.originalIntermediateAttributes()
            : plan.intermediateAttributes();
        Set<String> originalIntermediateNames = originalIntermediateAttributes.stream()
            .map(NamedExpression::name)
            .collect(Collectors.toSet());

        // The first intermediate attributes are the grouping keys.
        int idx = 0;
        for (int g = 0; g < plan.groupings().size(); g++) {
            intermediateAttributes.add(plan.intermediateAttributes().get(idx++));
        }

        // The following intermediate attributes are the aggregates states.
        // They come in the same order as the aggregates.
        for (NamedExpression aggOrKey : plan.aggregates()) {
            if ((aggOrKey instanceof Alias alias && alias.child() instanceof AggregateFunction) == false) {
                // This is a grouping key and has already been added to the intermediate attributes.
                continue;
            }

            AggregateFunction aggFn = (AggregateFunction) ((Alias) aggOrKey).child();
            boolean aggFnNeedsCorrection = aggFn instanceof CountApproximate || aggFn instanceof Sum;

            List<IntermediateStateDesc> stateDescs = AggregateMapper.intermediateStateDesc(aggFn, plan.groupings().isEmpty() == false);
            for (IntermediateStateDesc desc : stateDescs) {
                Attribute attr = plan.intermediateAttributes().get(idx++);

                if (aggFnNeedsCorrection && desc.type() != ElementType.BOOLEAN) {
                    // Create a new alias for the uncorrected value, and reuse the existing attribute for the corrected value.
                    Alias uncorrectedAlias = new Alias(
                        Source.EMPTY,
                        Attribute.rawTemporaryName(attr.name(), "uncorrected"),
                        attr,
                        null,
                        true
                    );
                    intermediateAttributes.add(uncorrectedAlias.toAttribute());
                    Expression corrected = new Div(
                        Source.EMPTY,
                        uncorrectedAlias.toAttribute(),
                        originalIntermediateNames.contains(attr.name()) ? sampleProbability : bucketSampleProbability
                    );
                    Alias correctedAlias = new Alias(Source.EMPTY, attr.name(), corrected, attr.id(), attr.synthetic());
                    sampleCorrections.add(correctedAlias);
                } else {
                    intermediateAttributes.add(attr);
                }
            }
        }

        return intermediateAttributes;
    }

    /**
     * Returns (new) uncorrected aggregates, and collects the sample correction
     * expressions that need to be applied in {@code sampleCorrections}.
     */
    private List<? extends NamedExpression> correctAggregates(AggregateExec plan, List<Alias> sampleCorrections) {
        List<NamedExpression> aggregates = new ArrayList<>();

        assert plan instanceof IsSampled : "the rule only corrects sampled aggregates";
        Expression sampleProbability = ((IsSampled) plan).sampleProbability();
        Expression bucketSampleProbability = new Div(
            Source.EMPTY,
            sampleProbability,
            Literal.integer(Source.EMPTY, ApproximationPlan.BUCKET_COUNT)
        );

        // Only an approximated aggregate has bucket aggregates. A sampled time-series aggregate has just original ones.
        List<? extends NamedExpression> originalAggregates = plan instanceof SampledAggregateExec sampledAggregate
            ? sampledAggregate.originalAggregates()
            : plan.aggregates();
        Set<String> originalAggregatesNames = originalAggregates.stream().map(NamedExpression::name).collect(Collectors.toSet());

        // The following intermediate attributes are the aggregates states.
        // They come in the same order as the aggregates.
        for (NamedExpression aggOrKey : plan.aggregates()) {
            if ((aggOrKey instanceof Alias alias && alias.child() instanceof AggregateFunction) == false) {
                // This is a grouping key.
                aggregates.add(aggOrKey);
                continue;
            }

            Attribute attr = aggOrKey.toAttribute();
            AggregateFunction aggFn = (AggregateFunction) ((Alias) aggOrKey).child();
            boolean aggFnNeedsCorrection = aggFn instanceof CountApproximate || aggFn instanceof Sum;

            if (aggFnNeedsCorrection) {
                // Create a new alias for the uncorrected value, and reuse the existing attribute for the corrected value.
                Alias uncorrectedAlias = new Alias(Source.EMPTY, Attribute.rawTemporaryName(attr.name(), "uncorrected"), aggFn, null, true);
                aggregates.add(uncorrectedAlias);
                Expression corrected = new Div(
                    Source.EMPTY,
                    uncorrectedAlias.toAttribute(),
                    originalAggregatesNames.contains(attr.name()) ? sampleProbability : bucketSampleProbability
                );
                Alias correctedAlias = ((Alias) aggOrKey).replaceChild(corrected);
                sampleCorrections.add(correctedAlias);
            } else {
                aggregates.add(aggOrKey);
            }
        }

        return aggregates;
    }
}
