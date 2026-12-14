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
import org.elasticsearch.xpack.esql.plan.logical.SampledTimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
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
 * {@code FROM data | SAMPLE prob | commands | STATS aggs | EVAL sample_correction}
 * </pre>
 * In a time-series query, the rows of the approximated aggregate are time series, produced by a sampled
 * time-series aggregate ({@link SampledTimeSeriesAggregateExec}) below it. That one is replaced by a regular
 * time-series aggregate, and whole time series are sampled instead of rows, with the probability and seed of the
 * sampled time-series aggregate. The approximated aggregate has the same probability, and corrects for the sampling
 * of time series:
 * <pre>
 * {@code TS data | commands | SAMPLED_TS_STATS[prob, seed] ts_aggs | commands | SAMPLED_STATS[prob] aggs}
 * </pre>
 * is transformed into:
 * <pre>
 * {@code TS data | WHERE TSID_HASH(_tsid, seed) < prob | commands | TS_STATS ts_aggs | commands | STATS aggs
 *     | EVAL sample_correction}
 * </pre>
 * In general, the probability of the aggregate is the probability with which its input rows are sampled, however
 * they are sampled, and the aggregate corrects for that probability.
 */
public class ReplaceSampledStatsBySampleAndStats extends PhysicalOptimizerRules.OptimizerRule<SampledAggregateExec> {

    private final Runnable registerApproximatedApplied;

    public ReplaceSampledStatsBySampleAndStats(Runnable registerApproximatedApplied) {
        this.registerApproximatedApplied = registerApproximatedApplied;
    }

    @Override
    protected PhysicalPlan rule(SampledAggregateExec plan) {
        // Partial input is already corrected for sampling.
        if (plan.getMode().isInputPartial()) {
            return new AggregateExec(
                plan.source(),
                plan.child(),
                plan.groupings(),
                plan.aggregates(),
                plan.getMode(),
                plan.intermediateAttributes(),
                plan.estimatedRowSize()
            );
        }

        assert (double) Foldables.literalValueOf(plan.sampleProbability()) < 1.0;

        registerApproximatedApplied.run();

        PhysicalPlan child = addSample(plan.child(), plan.sampleProbability(), null, null);

        List<Alias> sampleCorrections = new ArrayList<>();
        List<Attribute> intermediateAttributes;
        List<? extends NamedExpression> aggregates;
        switch (plan.getMode()) {
            case INITIAL:
                // In initial mode: correct the intermediate attributes for sampling.
                intermediateAttributes = correctIntermediateAttributes(plan, sampleCorrections);
                aggregates = plan.aggregates();
                break;
            case SINGLE:
                // In single mode: correct the final aggregates for sampling.
                intermediateAttributes = plan.intermediateAttributes();
                aggregates = correctAggregates(plan, sampleCorrections);
                break;
            case INTERMEDIATE, FINAL:
                // fall through
            case null:
                throw new IllegalStateException("Unexpected aggregator mode: " + plan.getMode());
        }

        PhysicalPlan result = new AggregateExec(
            plan.source(),
            child,
            plan.groupings(),
            aggregates,
            plan.getMode(),
            intermediateAttributes,
            plan.estimatedRowSize()
        );
        if (sampleCorrections.isEmpty() == false) {
            result = new ProjectExec(Source.EMPTY, new EvalExec(Source.EMPTY, result, sampleCorrections), plan.output());
        }
        return result;
    }

    /**
     * Adds sampling in the appropriate place(s): {@code SAMPLE} to sample rows, or
     * {@code WHERE TSID_HASH(_tsid, seed) < prob} to sample whole time series (see {@link #tsidSample}). A sampled
     * time-series aggregate is replaced by a regular one, and below it, whole time series are sampled with its sample
     * probability and seed.
     *
     * @param plan the plan to add sampling to
     * @param sampleProbability the probability to sample with; a sampled time-series aggregate has the same one
     * @param seed the seed of {@code TSID_HASH} to sample time series with, or {@code null} to sample rows
     * @param tsid the {@code _tsid} to sample time series by, or {@code null} to sample rows
     */
    private PhysicalPlan addSample(PhysicalPlan plan, Expression sampleProbability, @Nullable Expression seed, @Nullable Attribute tsid) {
        assert (seed == null) == (tsid == null) : "seed and tsid must both be set to sample time series";
        return switch (plan) {
            case SampledTimeSeriesAggregateExec tsAgg -> {
                assert sampleProbability.equals(tsAgg.sampleProbability())
                    : "aggregate and time-series aggregate with different sample probabilities";
                Expression tsAggSeed = Literal.fromLong(Source.EMPTY, tsAgg.seed());
                // The data node phase of a time-series aggregate samples the same time series as its coordinator phase.
                assert tsid == null || (tsid.equals(tsAgg.tsid()) && seed.equals(tsAggSeed))
                    : "time-series aggregate phases that sample different time series";
                yield tsAgg.withoutSampling().replaceChild(addSample(tsAgg.child(), tsAgg.sampleProbability(), tsAggSeed, tsAgg.tsid()));
            }
            // A time-series aggregate below a sampled aggregate is always sampled (see ApproximationPlan).
            case TimeSeriesAggregateExec ignored -> throw new IllegalStateException("time-series aggregate isn't sampled");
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

    private LogicalPlan addSample(LogicalPlan plan, Expression sampleProbability, @Nullable Expression seed, @Nullable Attribute tsid) {
        assert (seed == null) == (tsid == null) : "seed and tsid must both be set to sample time series";
        return switch (plan) {
            case SampledTimeSeriesAggregate tsAgg -> {
                assert sampleProbability.equals(tsAgg.sampleProbability())
                    : "aggregate and time-series aggregate with different sample probabilities";
                Expression tsAggSeed = Literal.fromLong(Source.EMPTY, tsAgg.seed());
                // The data node phase of a time-series aggregate samples the same time series as its coordinator phase.
                assert tsid == null || (tsid.equals(tsAgg.tsid()) && seed.equals(tsAggSeed))
                    : "time-series aggregate phases that sample different time series";
                yield tsAgg.withoutSampling().replaceChild(addSample(tsAgg.child(), tsAgg.sampleProbability(), tsAggSeed, tsAgg.tsid()));
            }
            // A time-series aggregate below a sampled aggregate is always sampled (see ApproximationPlan).
            case TimeSeriesAggregate ignored -> throw new IllegalStateException("time-series aggregate isn't sampled");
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
    private static Expression tsidSample(Attribute tsid, Expression sampleProbability, Expression seed) {
        return new LessThan(Source.EMPTY, new TsidHash(Source.EMPTY, tsid, seed), sampleProbability);
    }

    private List<Attribute> correctIntermediateAttributes(SampledAggregateExec plan, List<Alias> sampleCorrections) {
        List<Attribute> intermediateAttributes = new ArrayList<>();

        Expression bucketSampleProbability = new Div(
            Source.EMPTY,
            plan.sampleProbability(),
            Literal.integer(Source.EMPTY, ApproximationPlan.BUCKET_COUNT)
        );

        Set<String> originalIntermediateNames = plan.originalIntermediateAttributes()
            .stream()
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
                        originalIntermediateNames.contains(attr.name()) ? plan.sampleProbability() : bucketSampleProbability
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

    private List<? extends NamedExpression> correctAggregates(SampledAggregateExec plan, List<Alias> sampleCorrections) {
        List<NamedExpression> aggregates = new ArrayList<>();

        Expression bucketSampleProbability = new Div(
            Source.EMPTY,
            plan.sampleProbability(),
            Literal.integer(Source.EMPTY, ApproximationPlan.BUCKET_COUNT)
        );

        Set<String> originalAggregatesNames = plan.originalAggregates().stream().map(NamedExpression::name).collect(Collectors.toSet());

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
                    originalAggregatesNames.contains(attr.name()) ? plan.sampleProbability() : bucketSampleProbability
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
