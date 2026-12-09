/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Evaluates functions for every position in the block, resulting in a
 * new block which is appended to the page.
 * {@snippet lang="txt" :
 * ┌──────┬──────────┬────────────┐    ┌──────┬──────────┬────────────┬─────────────┐
 * │  ref │ class    │ discovered │    │  ref │ class    │ discovered │ day_of_week │
 * ├──────┼──────────┼────────────┤    ├──────┼──────────┼────────────┼─────────────┤
 * │  173 │ Euclid   │ 1993-01-01 │    │  173 │ Euclid   │ 1993-01-01 │ Friday      │
 * │ 2317 │ Keter    │ 1922-01-01 │    │ 2317 │ Keter    │ 1922-01-01 │ Sunday      │
 * │ 2639 │ Euclid   │ 2010-01-01 │ -> │ 2639 │ Euclid   │ 2010-01-01 │ Friday      │
 * │ 3000 │ Thaumiel │ 1971-01-01 │    │ 3000 │ Thaumiel │ 1971-01-01 │ Friday      │
 * │ 3001 │ Euclid   │ 2000-01-02 │    │ 3001 │ Euclid   │ 2000-01-02 │ Sunday      │
 * │ 5000 │ Safe     │ 2020-12-04 │    │ 5000 │ Safe     │ 2020-12-04 │ Friday      │
 * └──────┴──────────┴────────────┘    └──────┴──────────┴────────────┴─────────────┘
 * }
 * <p>
 *     {@link ExpressionEvaluator}s are the things that actually evaluate the function.
 *     They form a tree. {@code ADD(LENGTH(class) + DATE_EXTRACT("year", discovered))}
 *     looks like:
 * </p>
 * {@snippet lang="txt" :
 *                     ┌─────┐
 *                     │ ADD │
 *                     └──┬──┘
 *        ┌───────────────┴───────────────┐
 *        ▼                               ▼
 *   ┌────────┐                    ┌──────────────┐
 *   │ LENGTH │                    │ DATE_EXTRACT │
 *   └────┬───┘                    └──────┬───────┘
 *        │                    ┌──────────┴──────────┐
 *        ▼                    ▼                     ▼
 * ┌─────────────┐    ┌─────────────────┐  ┌──────────────────┐
 * │ LOAD(class) │    │ LITERAL("year") │  │ LOAD(discovered) │
 * └─────────────┘    └─────────────────┘  └──────────────────┘
 * }
 * <p>
 *     And it evaluates like:
 * </p>
 * {@snippet lang="txt" :
 * ┌──────┬──────────┬────────────┐    ┌──────┬──────────┬────────────┬────────┐
 * │  ref │ class    │ discovered │    │  ref │ class    │ discovered │ result │
 * ├──────┼──────────┼────────────┤    ├──────┼──────────┼────────────┼────────┤
 * │  173 │ Euclid   │ 1993-01-01 │    │  173 │ Euclid   │ 1993-01-01 │   1999 │
 * │ 2317 │ Keter    │ 1922-01-01 │    │ 2317 │ Keter    │ 1922-01-01 │   1927 │
 * │ 2639 │ Euclid   │ 2010-01-01 │ -> │ 2639 │ Euclid   │ 2010-01-01 │   2016 │
 * │ 3000 │ Thaumiel │ 1971-01-01 │    │ 3000 │ Thaumiel │ 1971-01-01 │   1979 │
 * │ 3001 │ Euclid   │ 2000-01-02 │    │ 3001 │ Euclid   │ 2000-01-02 │   2006 │
 * │ 5000 │ Safe     │ 2020-12-04 │    │ 5000 │ Safe     │ 2020-12-04 │   2024 │
 * └──────┴──────────┴────────────┘    └──────┴──────────┴────────────┴────────┘
 * }
 * <p>
 *     A single {@code EvalOperator} may hold several mutually independent evaluators and append all of their
 *     result blocks to the page in one step. {@link Page#appendBlock(Block)} copies the whole block-reference
 *     array on every call, so a chain of N single-evaluator operators copies about N&sup2;/2 block references
 *     per page (untracked by any circuit breaker). A query like {@code FILLNULL <value> ON *} expands to one
 *     evaluator per column, so that cost grows quadratically with the number of columns. Batching the
 *     independent evaluators of a single {@code EVAL} into one operator turns that into a single
 *     {@link Page#appendBlocks(Block[])} per batch. Only evaluators that do not reference each other may share
 *     a batch; the caller ({@code LocalExecutionPlanner.planEval}) groups them accordingly.
 * </p>
 */
public class EvalOperator extends AbstractPageMappingOperator {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(EvalOperator.class);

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

    /**
     * Describe an operator holding {@code evaluators}. A single-evaluator operator keeps the historical
     * {@code EvalOperator[evaluator=...]} form; a batch uses the bounded {@code [evaluators=[...]]} rendering.
     */
    static String describe(String name, List<?> evaluators) {
        if (evaluators.size() == 1) {
            return name + "[evaluator=" + evaluators.get(0) + "]";
        }
        return name + "[evaluators=" + describeEvaluators(evaluators) + "]";
    }

    public record EvalOperatorFactory(List<ExpressionEvaluator.Factory> evaluators) implements OperatorFactory {

        /** Convenience for the common single-evaluator {@code EVAL}. */
        public EvalOperatorFactory(ExpressionEvaluator.Factory evaluator) {
            this(List.of(evaluator));
        }

        @Override
        public Operator get(DriverContext driverContext) {
            List<ExpressionEvaluator> built = new ArrayList<>(evaluators.size());
            boolean building = true;
            try {
                for (ExpressionEvaluator.Factory factory : evaluators) {
                    built.add(factory.get(driverContext));
                }
                // All evaluators built; the operator now owns them and releases them on its own failure.
                building = false;
                return new EvalOperator(driverContext, built);
            } finally {
                if (building) {
                    Releasables.closeWhileHandlingException(built.toArray(ExpressionEvaluator[]::new));
                }
            }
        }

        @Override
        public String describe() {
            return EvalOperator.describe("EvalOperator", evaluators);
        }
    }

    private final DriverContext ctx;
    private final ExpressionEvaluator[] evaluators;
    private final long evaluatorsRamBytesUsed;
    /**
     * Per-evaluator {@code process} nanoseconds, or {@code null} for a single-evaluator operator (whose timing is
     * fully captured by the operator-wide {@code process_nanos}). Populated only for batches so the profile can show
     * which evaluator of a wide {@code EVAL} is slow, and accumulated across pages in {@link #process(Page)}.
     * <p>
     *     Capped at {@link #MAX_DESCRIBED_EVALUATORS} entries, matching the operator description: a {@code FILLNULL
     *     <value> ON *} batch can hold thousands of evaluators, and timing every one would add thousands of longs to
     *     every status update and PROFILE entry. The description lists only the first {@link #MAX_DESCRIBED_EVALUATORS},
     *     so a timing beyond that index could not be matched back to an expression anyway; the entries here therefore
     *     line up one-to-one with the evaluators named in the description.
     */
    private final long[] evaluatorNanos;
    /**
     * Cached {@link #toString()} representation. The evaluator trees are immutable after construction, so their
     * combined string form is deterministic. {@link Driver} reads this on every status update; caching avoids walking
     * every evaluator tree per call, which matters for the wide batches this operator targets. Bounded by
     * {@link #describeEvaluators} so it stays small for those wide batches.
     */
    private final String description;

    public EvalOperator(DriverContext ctx, List<ExpressionEvaluator> evaluators) {
        this.ctx = ctx;
        this.evaluators = evaluators.toArray(ExpressionEvaluator[]::new);
        this.evaluatorNanos = this.evaluators.length > 1 ? new long[Math.min(this.evaluators.length, MAX_DESCRIBED_EVALUATORS)] : null;
        long ramBytesUsed = 0;
        for (ExpressionEvaluator evaluator : this.evaluators) {
            ramBytesUsed += evaluator.baseRamBytesUsed();
        }
        this.evaluatorsRamBytesUsed = ramBytesUsed;
        this.description = describe(getClass().getSimpleName(), evaluators);
        boolean success = false;
        try {
            ctx.breaker().addEstimateBytesAndMaybeBreak(BASE_RAM_BYTES_USED + evaluatorsRamBytesUsed, "ESQL");
            success = true;
        } finally {
            if (success == false) {
                Releasables.closeWhileHandlingException(this.evaluators);
            }
        }
    }

    /** Convenience for the common single-evaluator {@code EVAL}. */
    public EvalOperator(DriverContext ctx, ExpressionEvaluator evaluator) {
        this(ctx, List.of(evaluator));
    }

    @Override
    protected Page process(Page page) {
        if (evaluators.length == 1) {
            return page.appendBlock(evaluators[0].eval(page));
        }
        Block[] blocks = new Block[evaluators.length];
        boolean success = false;
        try {
            for (int i = 0; i < evaluators.length; i++) {
                // A wide batch of expensive independent expressions can take a while; bail out between
                // evaluators if the driver was cancelled or early-terminated rather than evaluating the rest.
                // The finally below releases any blocks already produced if this throws.
                ctx.checkForEarlyTermination();
                if (i < evaluatorNanos.length) {
                    // Only the first MAX_DESCRIBED_EVALUATORS are timed; see evaluatorNanos for why.
                    long start = System.nanoTime();
                    blocks[i] = evaluators[i].eval(page);
                    evaluatorNanos[i] += System.nanoTime() - start;
                } else {
                    blocks[i] = evaluators[i].eval(page);
                }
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
    protected Status status(long processNanos, int pagesProcessed, long rowsReceived, long rowsEmitted) {
        // Snapshot the mutable accumulator so later pages don't change an already-reported status.
        return new Status(
            processNanos,
            pagesProcessed,
            rowsReceived,
            rowsEmitted,
            evaluatorNanos == null ? List.of() : List.of(new PerEvaluatorStatus(evaluatorNanos.clone()))
        );
    }

    @Override
    public String toString() {
        return description;
    }

    /**
     * The per-evaluator {@code process} nanoseconds of a batched {@code EVAL}, attached to the operator's
     * {@link AbstractPageMappingOperator.Status} as an {@link Operator.Status.ExtraStatus} so the profile can show
     * which evaluator of a wide {@code EVAL} is slow, without an {@code EvalOperator}-specific field on the status
     * every page-mapping operator shares. Present only for a batch of more than one evaluator; a single-evaluator
     * operator's timing is fully captured by the operator-wide {@code process_nanos}.
     * <p>
     *     Bounded by {@link #MAX_DESCRIBED_EVALUATORS}, matching the operator description: a {@code FILLNULL <value>
     *     ON *} batch can hold thousands of evaluators, and timing every one would add thousands of longs to every
     *     status update and PROFILE entry. The entries line up one-to-one with the evaluators named in the description.
     */
    public static class PerEvaluatorStatus extends Operator.Status.ExtraStatus {
        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Operator.Status.ExtraStatus.class,
            "eval_per_evaluator_nanos",
            PerEvaluatorStatus::new
        );

        public static final ProfileSchema<PerEvaluatorStatus> PROFILE_SCHEMA = ProfileSchema.fragment(
            PerEvaluatorStatus.class,
            (builder, status, params) -> {
                status.writeFields(builder);
                return builder;
            }
        ).required("process_nanos_per_evaluator", ProfileSchema.array(ProfileSchema.integer())).build();

        private final long[] processNanos;

        public PerEvaluatorStatus(long[] processNanos) {
            this.processNanos = processNanos;
        }

        PerEvaluatorStatus(StreamInput in) throws IOException {
            this(in.readVLongArray());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLongArray(processNanos);
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        /** The per-evaluator {@code process} nanoseconds, one entry per timed evaluator. */
        public long[] processNanos() {
            return processNanos;
        }

        @Override
        protected void toXContent(XContentBuilder builder, ToXContent.Params params) throws IOException {
            PROFILE_SCHEMA.write(builder, this, params);
        }

        private void writeFields(XContentBuilder builder) throws IOException {
            builder.startArray("process_nanos_per_evaluator");
            for (long nanos : processNanos) {
                builder.value(nanos);
            }
            builder.endArray();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            return Arrays.equals(processNanos, ((PerEvaluatorStatus) o).processNanos);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(processNanos);
        }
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
