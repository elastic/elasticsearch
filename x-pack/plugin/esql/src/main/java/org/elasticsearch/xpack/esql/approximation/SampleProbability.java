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
     * Substitutes the {@link PlaceHolder} in the approximation plan
     * by the actual sample probability. If the sample probability is 1.0, the
     * SampledAggregate is also replaced by a regular Aggregate, a SampledTimeSeriesAggregate
     * by a regular TimeSeriesAggregate, and the confidence interval by a trivial one.
     */
    public static LogicalPlan substitute(LogicalPlan logicalPlan, double sampleProbability) {
        logicalPlan = logicalPlan.transformExpressionsDown(PlaceHolder.class, prob -> Literal.fromDouble(Source.EMPTY, sampleProbability));
        if (sampleProbability == 1.0) {
            logicalPlan = logicalPlan.transformDown(SampledAggregate.class, SampleProbability::replaceSampledAggregate);
            logicalPlan = logicalPlan.transformDown(SampledTimeSeriesAggregate.class, SampledTimeSeriesAggregate::withoutSampling);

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
            logicalPlan = new PruneColumns().apply(logicalPlan);
        }

        logicalPlan.setOptimized();
        return logicalPlan;
    }

    /**
     * Substitutes the {@link PlaceHolder} in the approximation plan
     * in the given fork branch (identified by the branch index) by the actual sample
     * probability. If the sample probability is 1.0, the SampledAggregate is also
     * replaced by a regular Aggregate, and the bucket values are set to this
     * (non-sampled) aggregate value in that fork branch.
     */
    public static LogicalPlan substituteInForkBranch(LogicalPlan logicalPlan, double sampleProbability, int branchIndex) {
        logicalPlan = logicalPlan.transformUp(MergePlan.class, mergePlan -> {
            List<LogicalPlan> children = new ArrayList<>(mergePlan.children());
            assert branchIndex >= 0 && branchIndex < children.size();

            LogicalPlan child = children.get(branchIndex);
            child = child.transformExpressionsDown(PlaceHolder.class, prob -> Literal.fromDouble(Source.EMPTY, sampleProbability));
            if (sampleProbability == 1.0) {
                child = child.transformDown(SampledAggregate.class, SampleProbability::replaceSampledAggregate);
                child = child.transformDown(SampledTimeSeriesAggregate.class, SampledTimeSeriesAggregate::withoutSampling);
            }

            children.set(branchIndex, child);
            return mergePlan.replaceSubPlans(children).refreshOutput();
        });
        logicalPlan = new PruneColumns().apply(logicalPlan);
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
