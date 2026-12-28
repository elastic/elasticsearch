/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.approximation;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.LeafExpression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.ConfidenceInterval;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvAppend;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCount;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneColumns;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.SampledAggregate;
import org.elasticsearch.xpack.esql.plan.logical.SampledTimeSeriesAggregate;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The sample probability of an approximation plan. It isn't known when the plan is built by
 * {@link ApproximationPlan}, so the plan contains {@link PlaceHolder}s, which are substituted
 * by the actual probability after the subplans have run, see {@link Approximation}.
 * <p>
 * A probability of 1.0 means there's no sampling. Then the substitution also turns the plan
 * back into an exact one: the sampled aggregates become regular aggregates, and the confidence
 * intervals become zero-width intervals around the exact values.
 */
public class SampleProbability {

    private static final Literal ONE = Literal.fromDouble(Source.EMPTY, 1.0);

    private SampleProbability() {}

    /**
     * A placeholder expression in the main approximation plan, that is replaced
     * by the actual value after subplan execution.
     */
    public static class PlaceHolder extends LeafExpression {

        private final int id;

        public PlaceHolder(Source source, int id) {
            super(source);
            this.id = id;
        }

        @Override
        public Nullability nullable() {
            // This placeholder is always replaced with a concrete non-null double value before execution,
            // so it must not be treated as nullable by optimizer rules (e.g. FoldNull, PropagateNullable).
            return Nullability.FALSE;
        }

        @Override
        public DataType dataType() {
            return DataType.DOUBLE;
        }

        @Override
        public String getWriteableName() {
            throw new UnsupportedOperationException("not serialized");
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            throw new UnsupportedOperationException("not serialized");
        }

        @Override
        protected NodeInfo<? extends Expression> info() {
            return NodeInfo.create(this, PlaceHolder::new, id);
        }

        public int id() {
            return id;
        }

        @Override
        public String nodeName() {
            return "SampleProbabilityPlaceHolder";
        }

        @Override
        public String toString() {
            return nodeName() + "[" + id + "]";
        }

        @Override
        public boolean equals(Object obj) {
            return obj != null && getClass() == obj.getClass() && id == ((PlaceHolder) obj).id;
        }

        @Override
        public int hashCode() {
            return id;
        }
    }

    /**
     * Substitutes the given {@link PlaceHolder} in the approximation plan by the actual probability.
     * <p>
     * A sampled aggregate with a probability of 1.0 is replaced by a regular Aggregate, and a sampled
     * time-series aggregate with a probability of 1.0 by a regular TimeSeriesAggregate. When nothing is
     * sampled anymore, the confidence intervals are replaced by trivial ones.
     * <p>
     * In a query with a merge (FORK), each branch has its own placeholders. If a sampled aggregate in a branch
     * gets a probability of 1.0, the confidence intervals are kept: they're after the merge, and the other
     * branches may be sampled. Instead, the bucket values are set to the (non-sampled) aggregate value in that
     * branch.
     */
    public static LogicalPlan substitute(LogicalPlan logicalPlan, Expression placeHolder, double sampleProbability, boolean isForkBranch) {
        assert placeHolder instanceof PlaceHolder : "not a placeholder: " + placeHolder;
        Literal literal = Literal.fromDouble(Source.EMPTY, sampleProbability);
        logicalPlan = logicalPlan.transformExpressionsDown(PlaceHolder.class, prob -> prob.equals(placeHolder) ? literal : prob);

        if (sampleProbability == 1.0) {
            logicalPlan = logicalPlan.transformDown(
                SampledAggregate.class,
                aggregate -> ONE.equals(aggregate.sampleProbability()) ? replaceSampledAggregate(aggregate) : aggregate
            );
            logicalPlan = logicalPlan.transformDown(
                SampledTimeSeriesAggregate.class,
                tsAgg -> ONE.equals(tsAgg.sampleProbability()) ? tsAgg.withoutSampling() : tsAgg
            );
            if (isForkBranch) {
                // The buckets of the branch have the (non-sampled) aggregate value.
                logicalPlan = logicalPlan.transformUp(MergePlan.class, MergePlan::refreshOutput);
            } else if (logicalPlan.noneMatch(plan -> plan instanceof SampledAggregate || plan instanceof SampledTimeSeriesAggregate)) {
                // When there's no sampling: replace the confidence intervals by
                // trivial ones (lower bound and upper bound of the actual value,
                // and confidence of 1.0), and then prune all bucket-related fields.
                // This is far more efficient than aggregating all buckets.
                logicalPlan = logicalPlan.transformExpressionsDown(ConfidenceInterval.class, ci -> {
                    // For multivalued aggs (that occur in the case of INLINE STATS ... BY mv_field),
                    // set result of the CONFIDENCE_INTERVAL function to NULL. Otherwise, set it to
                    // [single_value, single_value, 1.0], which represents the zero-width confidence
                    // interval around single_value, with certified=true.
                    Expression value = ci.arguments().getFirst();
                    return new Case(
                        Source.EMPTY,
                        new Equals(Source.EMPTY, new MvCount(Source.EMPTY, value), Literal.integer(Source.EMPTY, 1)),
                        List.of(
                            new MvAppend(Source.EMPTY, new MvAppend(Source.EMPTY, value, value), Literal.fromDouble(Source.EMPTY, 1.0)),
                            Literal.NULL
                        )
                    );
                });
            }
            logicalPlan = new PruneColumns().apply(logicalPlan);
        }

        // TODO: when points are sampled, the confidence intervals don't capture the error of sampling points:
        // their buckets are by time series, and without sampling time series, they're trivial.
        logicalPlan.setOptimized();
        return logicalPlan;
    }

    /**
     * Replaces the {@link SampledAggregate} by a normal {@link Aggregate},
     * and adds {@link Eval}s for each bucket, setting it to the exact value.
     */
    private static LogicalPlan replaceSampledAggregate(SampledAggregate sampledAggregate) {
        Map<String, Attribute> originalAggregates = sampledAggregate.originalAggregates()
            .stream()
            .collect(Collectors.toMap(ne -> Attribute.rawTemporaryName(ne.name()), NamedExpression::toAttribute));

        List<Alias> fields = new ArrayList<>();
        for (NamedExpression aggOrKey : sampledAggregate.aggregates()) {
            if ((aggOrKey instanceof Alias alias && alias.child() instanceof AggregateFunction) == false || aggOrKey.synthetic() == false) {
                continue;
            }
            int bucketIdentifierIndex = aggOrKey.name()
                .indexOf(
                    Attribute.SYNTHETIC_ATTRIBUTE_NAME_SEPARATOR + ApproximationPlan.BUCKET_NAME_PART
                        + Attribute.SYNTHETIC_ATTRIBUTE_NAME_SEPARATOR
                );
            if (bucketIdentifierIndex != -1) {
                String originalAggregateName = aggOrKey.name().substring(0, bucketIdentifierIndex);
                Attribute originalAggregate = originalAggregates.get(originalAggregateName);
                fields.add(((Alias) aggOrKey).replaceChild(originalAggregate != null ? originalAggregate : Literal.NULL));
            }
        }

        LogicalPlan result = sampledAggregate.child();
        if (sampledAggregate.originalAggregates().isEmpty() == false) {
            result = new Aggregate(sampledAggregate.source(), result, sampledAggregate.groupings(), sampledAggregate.originalAggregates());
        }
        if (fields.isEmpty() == false) {
            result = new Eval(Source.EMPTY, result, fields);
        }
        return result;
    }
}
