/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nulls;

// begin generated imports
$if(BytesRef)$
import org.apache.lucene.util.BytesRef;
$endif$
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.$Type$Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;

import java.util.List;
// end generated imports

/**
 * {@link ExpressionEvaluator} implementation for {@link Coalesce}.
 * This class is generated. Edit {@code X-CoalesceEvaluator.java.st} instead.
 */
abstract sealed class Coalesce$Type$Evaluator implements ExpressionEvaluator permits // checkstyle hack
    Coalesce$Type$Evaluator.Coalesce$Type$EagerEvaluator, // checkstyle hack
    Coalesce$Type$Evaluator.Coalesce$Type$LazyEvaluator {

    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(Coalesce$Type$Evaluator.class);

    static ExpressionEvaluator.Factory toEvaluator(EvaluatorMapper.ToEvaluator toEvaluator, List<Expression> children) {
        List<ExpressionEvaluator.Factory> childEvaluators = children.stream().map(toEvaluator::apply).toList();
        if (childEvaluators.stream().allMatch(ExpressionEvaluator.Factory::eagerEvalSafeInLazy)) {
            return new ExpressionEvaluator.Factory() {
                @Override
                public ExpressionEvaluator get(DriverContext context) {
                    return new Coalesce$Type$EagerEvaluator(
                        // comment to make spotless happy about line breaks
                        context,
                        childEvaluators.stream().map(x -> x.get(context)).toList()
                    );
                }

                @Override
                public String toString() {
                    return "Coalesce$Type$EagerEvaluator[values=" + childEvaluators + ']';
                }
            };
        }
        boolean[] eagerEvalSafe = new boolean[childEvaluators.size()];
        for (int i = 0; i < eagerEvalSafe.length; i++) {
            eagerEvalSafe[i] = childEvaluators.get(i).eagerEvalSafeInLazy();
        }
        return new ExpressionEvaluator.Factory() {
            @Override
            public ExpressionEvaluator get(DriverContext context) {
                return new Coalesce$Type$LazyEvaluator(
                    // comment to make spotless happy about line breaks
                    context,
                    childEvaluators.stream().map(x -> x.get(context)).toList(),
                    eagerEvalSafe
                );
            }

            @Override
            public String toString() {
                return "Coalesce$Type$LazyEvaluator[values=" + childEvaluators + ']';
            }
        };
    }

    protected final DriverContext driverContext;
    protected final List<ExpressionEvaluator> evaluators;

    protected Coalesce$Type$Evaluator(DriverContext driverContext, List<ExpressionEvaluator> evaluators) {
        this.driverContext = driverContext;
        this.evaluators = evaluators;
    }

    @Override
    public final $Type$Block eval(Page page) {
        return entireBlock(page);
    }

    /**
     * Evaluate COALESCE for an entire {@link Block} for as long as we can, then shift to
     * {@link #perPosition} evaluation.
     * <p>
     * Entire Block evaluation is the "normal" way to run the compute engine,
     * just calling {@link ExpressionEvaluator#eval}. It's much faster so we try
     * that first. For each evaluator, we {@linkplain ExpressionEvaluator#eval} and:
     * </p>
     * <ul>
     *     <li>If the {@linkplain Block} doesn't have any nulls we return it. COALESCE done.</li>
     *     <li>If the {@linkplain Block} is only nulls we skip it and try the next evaluator.</li>
     *     <li>If this is the last evaluator we just return it. COALESCE done.</li>
     *     <li>
     *         Otherwise, the {@linkplain Block} has mixed nulls and non-nulls so we merge
     *         it with the remaining evaluators position by position.
     *     </li>
     * </ul>
     */
    private $Type$Block entireBlock(Page page) {
        int lastFullBlockIdx = 0;
        while (true) {
            $Type$Block lastFullBlock = ($Type$Block) evaluators.get(lastFullBlockIdx++).eval(page);
            if (lastFullBlockIdx == evaluators.size() || lastFullBlock.asVector() != null) {
                return lastFullBlock;
            }
            if (lastFullBlock.areAllValuesNull()) {
                // Result is all nulls and isn't the last result so we don't need any of it.
                lastFullBlock.close();
                continue;
            }
            // The result has some nulls and some non-nulls.
            return perPosition(page, lastFullBlock, lastFullBlockIdx);
        }
    }

    /**
     * Pick each position's value independently. Our attempt to evaluate entire blocks has yielded
     * a block that contains some nulls and some non-nulls and we have
     * to fill in the nulls with the results of calling the remaining
     * evaluators.
     * <p>
     * This <strong>must not</strong> return warnings caused by
     * evaluating positions for which a previous evaluator returned
     * non-null. These are positions that, at least from the perspective
     * of a compute engine user, don't <strong>have</strong> to be
     * evaluated. Put another way, this must function as though
     * {@code COALESCE} were per-position lazy. It can manage that
     * any way it likes.
     * </p>
     */
    protected abstract $Type$Block perPosition(Page page, $Type$Block lastFullBlock, int firstToEvaluate);

    @Override
    public final String toString() {
        return getClass().getSimpleName() + "[values=" + evaluators + ']';
    }

    @Override
    public long baseRamBytesUsed() {
        long baseRamBytesUsed = BASE_RAM_BYTES_USED;
        for (ExpressionEvaluator e : evaluators) {
            baseRamBytesUsed += e.baseRamBytesUsed();
        }
        return baseRamBytesUsed;
    }

    @Override
    public final void close() {
        Releasables.closeExpectNoException(() -> Releasables.close(evaluators));
    }

    /**
     * Evaluates {@code COALESCE} eagerly per position if entire-block evaluation fails.
     * First we evaluate all remaining evaluators, and then we pluck the first non-null
     * value from each one. This is <strong>much</strong> faster than
     * {@link Coalesce$Type$LazyEvaluator} but will include spurious warnings if any of the
     * evaluators make them so we only use it for evaluators that are
     * {@link Factory#eagerEvalSafeInLazy safe} to evaluate eagerly
     * in a lazy environment.
     */
    static final class Coalesce$Type$EagerEvaluator extends Coalesce$Type$Evaluator {
        Coalesce$Type$EagerEvaluator(DriverContext driverContext, List<ExpressionEvaluator> evaluators) {
            super(driverContext, evaluators);
        }

        @Override
        protected $Type$Block perPosition(Page page, $Type$Block lastFullBlock, int firstToEvaluate) {
$if(BytesRef)$
            BytesRef scratch = new BytesRef();
$endif$
            int positionCount = page.getPositionCount();
            $Type$Block[] flatten = new $Type$Block[evaluators.size() - firstToEvaluate + 1];
            try {
                flatten[0] = lastFullBlock;
                for (int f = 1; f < flatten.length; f++) {
                    flatten[f] = ($Type$Block) evaluators.get(firstToEvaluate + f - 1).eval(page);
                }
                try (
                    $Type$Block.Builder result = driverContext.blockFactory() //
                        .new$Type$BlockBuilder(positionCount)
                ) {
                    position: for (int p = 0; p < positionCount; p++) {
                        for ($Type$Block f : flatten) {
                            if (false == f.isNull(p)) {
                                result.copyFrom(f, p$if(BytesRef)$, scratch$endif$);
                                continue position;
                            }
                        }
                        result.appendNull();
                    }
                    return result.build();
                }
            } finally {
                Releasables.close(flatten);
            }
        }
    }

    /**
     * Evaluates {@code COALESCE} lazily if entire-block evaluation fails. Each remaining
     * evaluator runs once, on the positions that are still null, and the page is filtered
     * once for it rather than once per position. Evaluators that are
     * {@link Factory#eagerEvalSafeInLazy safe} to evaluate eagerly, like field loads and
     * literals, run on the whole page and need no filtering.
     */
    static final class Coalesce$Type$LazyEvaluator extends Coalesce$Type$Evaluator {
        private final boolean[] eagerEvalSafe;

        Coalesce$Type$LazyEvaluator(
            // comment to make spotless happy about line breaks
            DriverContext driverContext,
            List<ExpressionEvaluator> evaluators,
            boolean[] eagerEvalSafe
        ) {
            super(driverContext, evaluators);
            this.eagerEvalSafe = eagerEvalSafe;
        }

        @Override
        protected $Type$Block perPosition(Page page, $Type$Block lastFullBlock, int firstToEvaluate) {
$if(BytesRef)$
            BytesRef scratch = new BytesRef();
$endif$
            int positionCount = page.getPositionCount();
            $Type$Block[] blocks = new $Type$Block[evaluators.size() - firstToEvaluate + 1];
            try {
                blocks[0] = lastFullBlock;
                // Position p's value is at valuePosition[p] of blocks[valueBlock[p]], and it's null if valueBlock[p] is -1.
                // These arrays are page-sized and short-lived, so they're deliberately not tracked by the breaker.
                int[] valueBlock = new int[positionCount];
                int[] valuePosition = new int[positionCount];
                int[] remaining = new int[positionCount];
                int remainingCount = 0;
                for (int p = 0; p < positionCount; p++) {
                    if (lastFullBlock.isNull(p)) {
                        valueBlock[p] = -1;
                        remaining[remainingCount++] = p;
                    } else {
                        valuePosition[p] = p;
                    }
                }
                for (int b = 1; b < blocks.length && remainingCount > 0; b++) {
                    int e = firstToEvaluate + b - 1;
                    boolean fullPage = eagerEvalSafe[e];
                    if (fullPage) {
                        blocks[b] = ($Type$Block) evaluators.get(e).eval(page);
                    } else {
                        Page remainingPage = page.filter(false, remaining, 0, remainingCount);
                        try {
                            blocks[b] = ($Type$Block) evaluators.get(e).eval(remainingPage);
                        } finally {
                            remainingPage.releaseBlocks();
                        }
                    }
                    int stillNull = 0;
                    for (int i = 0; i < remainingCount; i++) {
                        int p = remaining[i];
                        int position = fullPage ? p : i;
                        if (blocks[b].isNull(position)) {
                            remaining[stillNull++] = p;
                        } else {
                            valueBlock[p] = b;
                            valuePosition[p] = position;
                        }
                    }
                    remainingCount = stillNull;
                }
                try (
                    $Type$Block.Builder result = driverContext.blockFactory() //
                        .new$Type$BlockBuilder(positionCount)
                ) {
                    for (int p = 0; p < positionCount; p++) {
                        if (valueBlock[p] < 0) {
                            result.appendNull();
                        } else {
                            result.copyFrom(blocks[valueBlock[p]], valuePosition[p]$if(BytesRef)$, scratch$endif$);
                        }
                    }
                    return result.build();
                }
            } finally {
                Releasables.close(blocks);
            }
        }
    }
}
