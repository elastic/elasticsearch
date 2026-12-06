/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.List;

/**
 * Like {@link EvalOperator}, but evaluates several mutually independent expressions against the same input
 * {@link Page} and appends all of their result blocks to the page in a single step.
 * <p>
 *     {@link EvalOperator} appends one block at a time, and {@link Page#appendBlock(Block)} copies the whole
 *     block-reference array on every call. A chain of N such operators therefore copies about N&sup2;/2 block
 *     references per page, and those copies are not tracked by any circuit breaker. A query like
 *     {@code FILLNULL <value> ON *} expands to one such {@link EvalOperator} per column, so the cost grows
 *     quadratically with the number of columns. Batching the independent expressions of a single {@code EVAL}
 *     into one operator turns that into a single {@link Page#appendBlocks(Block[])} per batch.
 * </p>
 * <p>
 *     Only expressions that do not reference each other may share a batch; the caller
 *     ({@code LocalExecutionPlanner.planEval}) groups them accordingly.
 * </p>
 */
public class MultiEvalOperator extends AbstractPageMappingOperator {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(MultiEvalOperator.class);

    /**
     * At most this many evaluators are listed in the operator description; the rest are summarised as a count. The
     * description is carried on every {@link Driver} status update and in the PROFILE response, and a wide batched
     * {@code EVAL} (such as {@code FILLNULL <value> ON *} over many columns) can hold hundreds of evaluators, so listing
     * them all would bloat that string without adding diagnostic value.
     */
    static final int MAX_DESCRIBED_EVALUATORS = 10;

    /**
     * A bounded {@code [e1, e2, ..., ... and N more]} rendering of the evaluators for the operator description, listing
     * at most {@link #MAX_DESCRIBED_EVALUATORS} of them. Used for both the factory's {@code describe()} and the operator's
     * {@link #toString()} so the two stay consistent.
     */
    static String describeEvaluators(List<?> evaluators) {
        int shown = Math.min(evaluators.size(), MAX_DESCRIBED_EVALUATORS);
        StringBuilder description = new StringBuilder("[");
        for (int i = 0; i < shown; i++) {
            if (i > 0) {
                description.append(", ");
            }
            description.append(evaluators.get(i));
        }
        int remaining = evaluators.size() - shown;
        if (remaining > 0) {
            if (shown > 0) {
                description.append(", ");
            }
            description.append("... and ").append(remaining).append(" more");
        }
        return description.append("]").toString();
    }

    public record MultiEvalOperatorFactory(List<ExpressionEvaluator.Factory> evaluators) implements OperatorFactory {

        @Override
        public Operator get(DriverContext driverContext) {
            List<ExpressionEvaluator> built = new ArrayList<>(evaluators.size());
            boolean success = false;
            try {
                for (ExpressionEvaluator.Factory factory : evaluators) {
                    built.add(factory.get(driverContext));
                }
                MultiEvalOperator operator = new MultiEvalOperator(driverContext, built);
                success = true;
                return operator;
            } finally {
                if (success == false) {
                    Releasables.closeWhileHandlingException(built.toArray(ExpressionEvaluator[]::new));
                }
            }
        }

        @Override
        public String describe() {
            return "MultiEvalOperator[evaluators=" + describeEvaluators(evaluators) + "]";
        }
    }

    private final DriverContext ctx;
    private final ExpressionEvaluator[] evaluators;
    private final long evaluatorsRamBytesUsed;
    /**
     * Cached {@link #toString()} representation. The evaluator trees are immutable after construction,
     * so their combined string form is deterministic. {@link Driver} reads this on every status update;
     * caching avoids walking every evaluator tree per call, which matters for the wide batches this
     * operator targets. Bounded by {@link #describeEvaluators} so it stays small for those wide batches.
     */
    private final String description;

    public MultiEvalOperator(DriverContext ctx, List<ExpressionEvaluator> evaluators) {
        this.ctx = ctx;
        this.evaluators = evaluators.toArray(ExpressionEvaluator[]::new);
        long ramBytesUsed = 0;
        for (ExpressionEvaluator evaluator : this.evaluators) {
            ramBytesUsed += evaluator.baseRamBytesUsed();
        }
        this.evaluatorsRamBytesUsed = ramBytesUsed;
        this.description = getClass().getSimpleName() + "[evaluators=" + describeEvaluators(List.of(this.evaluators)) + "]";
        ctx.breaker().addEstimateBytesAndMaybeBreak(BASE_RAM_BYTES_USED + evaluatorsRamBytesUsed, "ESQL");
    }

    @Override
    protected Page process(Page page) {
        Block[] blocks = new Block[evaluators.length];
        boolean success = false;
        try {
            for (int i = 0; i < evaluators.length; i++) {
                // A wide batch of expensive independent expressions can take a while; bail out between
                // columns if the driver was cancelled or early-terminated rather than evaluating the rest.
                // The finally below releases any blocks already produced if this throws.
                ctx.checkForEarlyTermination();
                blocks[i] = evaluators[i].eval(page);
            }
            Page result = page.appendBlocks(blocks);
            success = true;
            return result;
        } finally {
            if (success == false) {
                // The evaluated blocks were not handed off to a Page; release the ones already produced.
                Releasables.closeExpectNoException(blocks);
            }
        }
    }

    @Override
    public String toString() {
        return description;
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(
            () -> Releasables.closeExpectNoException(evaluators),
            () -> ctx.breaker().addWithoutBreaking(-BASE_RAM_BYTES_USED - evaluatorsRamBytesUsed),
            super::close
        );
    }
}
