/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.predicate.logical;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Reproducible;
import org.elasticsearch.xpack.esql.core.expression.predicate.Negatable;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;

import java.io.IOException;

public class And extends BinaryLogic implements Negatable<BinaryLogic>, Reproducible {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(Expression.class, "And", And::new);

    public And(Source source, Expression left, Expression right) {
        super(source, left, right, BinaryLogicOperation.AND);
    }

    private And(StreamInput in) throws IOException {
        super(in, BinaryLogicOperation.AND);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<And> info() {
        return NodeInfo.create(this, And::new, left(), right());
    }

    @Override
    protected And replaceChildren(Expression newLeft, Expression newRight) {
        return new And(source(), newLeft, newRight);
    }

    @Override
    public And swapLeftAndRight() {
        return new And(source(), right(), left());
    }

    @Override
    public Or negate() {
        return new Or(source(), Not.negate(left()), Not.negate(right()));
    }

    @Override
    protected Expression canonicalize() {
        // NB: this add a circular dependency between Predicates / Logical package
        return Predicates.combineAnd(Predicates.splitAnd(super.canonicalize()));
    }

    /**
     * Scores a conjunction as the sum of the scores of its two sides for the rows where the conjunction is true, and zero for
     * every other row.
     * <p>
     * Like the {@code must} clauses of a Lucene {@code bool} query, a row is only in the conjunction when both sides match,
     * so for a row that is false or null the searches below it do not add to its score. Whether the conjunction is true comes
     * from the evaluator of the conjunction itself, and the sides are summed by {@link BinaryLogic#toScorer}.
     * <p>
     * A disjunction needs no equivalent: a side that does not match already adds zero, because a search that does not
     * match and a plain condition both score zero, and a side that is a conjunction is gated by this method.
     */
    @Override
    public ExpressionEvaluator.Factory toScorer(ToScorer toScorer) {
        ExpressionEvaluator.Factory scores = super.toScorer(toScorer);
        ExpressionEvaluator.Factory matches = toScorer.toEvaluator().apply(this);
        return context -> {
            ExpressionEvaluator scoresEvaluator = scores.get(context);
            boolean success = false;
            try {
                AndScorer scorer = new AndScorer(context, scoresEvaluator, matches.get(context));
                success = true;
                return scorer;
            } finally {
                if (success == false) {
                    Releasables.closeExpectNoException(scoresEvaluator);
                }
            }
        };
    }

    /**
     * A conjunction without a search below it has no score to add, so it scores zero without being evaluated.
     */
    @Override
    public boolean contributesToScore() {
        return FullTextFunction.containsScoringSearch(this);
    }

    private record AndScorer(DriverContext driverContext, ExpressionEvaluator scores, ExpressionEvaluator matches)
        implements
            ExpressionEvaluator {
        private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(AndScorer.class);

        @Override
        public DoubleBlock eval(Page page) {
            int positions = page.getPositionCount();
            try (
                DoubleBlock score = (DoubleBlock) scores.eval(page);
                BooleanBlock isTrue = (BooleanBlock) matches.eval(page);
                DoubleVector.FixedBuilder builder = driverContext.blockFactory().newDoubleVectorFixedBuilder(positions)
            ) {
                for (int i = 0; i < positions; i++) {
                    boolean matched = isTrue.isNull(i) == false && isTrue.getBoolean(isTrue.getFirstValueIndex(i));
                    builder.appendDouble(i, matched ? score.getDouble(score.getFirstValueIndex(i)) : 0.0);
                }
                return builder.build().asBlock();
            }
        }

        @Override
        public long baseRamBytesUsed() {
            return BASE_RAM_BYTES_USED + scores.baseRamBytesUsed() + matches.baseRamBytesUsed();
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(scores, matches);
        }
    }
}
