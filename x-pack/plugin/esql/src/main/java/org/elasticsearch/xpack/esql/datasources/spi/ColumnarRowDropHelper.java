/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.Nullable;

import java.util.Arrays;

/**
 * Per-iterator helper for columnar readers (Parquet, ORC) implementing {@code error_mode: skip_row}.
 *
 * <h2>What this solves</h2>
 * A columnar batch presents all column values for the same set of rows simultaneously; a cell-level
 * coercion failure (numeric overflow, unparseable date string) must therefore drop the <em>whole row</em>
 * from the emitted page, not just null-fill the failing cell. This class accumulates per-cell failure
 * positions across all decoded columns for a batch and, at the emit point, applies {@link Block#filter}
 * to compact the page to the surviving (non-failed) rows. It also enforces the error budget
 * ({@code max_errors} / {@code max_error_ratio}) via a {@link SharedErrorBudget} that may be shared
 * with the adapter ({@code SchemaAdaptingIterator}) so the combined drop total is checked against a
 * single budget.
 *
 * <h2>Budget scope</h2>
 * One helper per iterator means the budget is per <em>file</em>, and on a range-split read per
 * <em>split</em> — so a {@code max_errors} of N tolerates up to N bad rows in each split rather than N
 * across the query, and the effective tolerance grows with the split count. This matches how the text
 * readers already scope theirs ({@code CsvFormatReader}); it is called out here because
 * {@code max_error_ratio} is the option that behaves intuitively under splitting and {@code max_errors}
 * is the one that does not.
 *
 * <h2>Lifecycle</h2>
 * <ol>
 *   <li>Create once per iterator via {@link #forPolicy} or {@link #forSharedBudget} /
 *       {@link #forSharedBudgetOwner} — all return {@code null} for non-{@code SKIP_ROW} modes so
 *       callers hold a nullable reference and pay zero overhead on the hot non-skip path.</li>
 *   <li>Per batch: call {@link #beginBatch(int)} with the number of source rows in the batch, then
 *       call {@link #markFailed(int)} for every coercion failure position (idempotent: multiple column
 *       failures on the same row count as one dropped row).</li>
 *   <li>At the emit point: call {@link #filterBlocks(Block[], BlockFactory)} to compact the blocks and
 *       remove all failed rows; call {@link #addToTotals(int, int)} to update the cumulative budget
 *       counters; call {@link #checkBudget()} to throw a
 *       {@link org.elasticsearch.xpack.esql.parser.ParsingException} (HTTP 400) if the configured
 *       error budget is exceeded.</li>
 * </ol>
 *
 * <h2>Coordinate spaces</h2>
 * All positions passed to {@link #markFailed} must be in the same coordinate space as the blocks
 * passed to {@link #filterBlocks} — the batch-level page coordinates where position 0 is the first row
 * in the current batch, and where the batch is exactly as wide as {@link #beginBatch} was told. A caller
 * on a path that pre-filters rows (late materialization, two-phase predicate evaluation) must keep every
 * column that can report a failure on the pre-filter side, where the batch is still whole, and consult
 * {@link #isFailed} there; positions reported after compaction would be in a different space.
 * {@code FormatReader#dropsRowsUnderPushedFilter} declines the pushdown by default rather than let a
 * reader silently mix the two spaces — a reader claims the pushdown only by overriding it. Both ends are
 * checked: {@link #markFailed} rejects an out-of-range position and {@link #filterBlocks} asserts each
 * block's width.
 *
 * <h2>Exception contract</h2>
 * Budget-exceeded failures surface as
 * {@link org.elasticsearch.xpack.esql.parser.ParsingException} (an HTTP 400 client-data error),
 * matching {@code CsvFormatReader.checkBudget}. NDJSON diverges with
 * {@code EsqlIllegalArgumentException}; this class uses
 * {@link org.elasticsearch.xpack.esql.parser.ParsingException} so a third variant is never introduced.
 */
public final class ColumnarRowDropHelper {

    /** Shared budget for cumulative error/row accounting. */
    private final SharedErrorBudget budget;
    /**
     * When {@code true}, {@link #addToTotals} charges both rows and errors to the budget
     * (reader/owner mode). When {@code false}, only errors are charged — the source rows were
     * already counted by the reader side that owns the budget (adapter mode).
     */
    private final boolean addsRows;

    /** Number of positions in the current batch. Set by {@link #beginBatch}. */
    private int batchSize;
    /**
     * Per-batch failure flags. Index = position in the current batch; {@code true} = at least one
     * coercion failure in that row (across any column). Allocated lazily and reused across batches
     * to avoid per-batch allocation in the hot path.
     */
    private boolean[] failed;
    /** Count of distinct failed positions in the current batch. */
    private int failedCount;

    private ColumnarRowDropHelper(SharedErrorBudget budget, boolean addsRows) {
        this.budget = budget;
        this.addsRows = addsRows;
    }

    /**
     * Factory method: returns a new helper when the error policy is {@link ErrorPolicy.Mode#SKIP_ROW},
     * or {@code null} for any other mode. Creates a private {@link SharedErrorBudget} — use
     * {@link #forSharedBudget} / {@link #forSharedBudgetOwner} when the budget must be shared with
     * a second helper. Callers store the result as a nullable field; a null reference means no helper
     * is active and all per-batch logic should be skipped — so the mode check belongs here and callers
     * should not repeat it.
     */
    @Nullable
    public static ColumnarRowDropHelper forPolicy(@Nullable ErrorPolicy policy, String fileLocation) {
        SharedErrorBudget budget = SharedErrorBudget.forPolicy(policy, fileLocation);
        return budget != null ? new ColumnarRowDropHelper(budget, true) : null;
    }

    /**
     * Creates a helper in <em>adapter mode</em> that shares the given {@link SharedErrorBudget}.
     * Returns {@code null} when {@code budget} is {@code null} (non-{@code SKIP_ROW} read — no
     * helper needed).
     * <p>
     * In adapter mode {@link #addToTotals} increments only the error count, not the row count,
     * because the source rows were already counted by the reader side that owns the budget
     * (see {@link #forSharedBudgetOwner}).
     */
    @Nullable
    public static ColumnarRowDropHelper forSharedBudget(@Nullable SharedErrorBudget budget) {
        return budget != null ? new ColumnarRowDropHelper(budget, false) : null;
    }

    /**
     * Creates a helper in <em>owner mode</em> that shares the given {@link SharedErrorBudget}.
     * Returns {@code null} when {@code budget} is {@code null} (non-{@code SKIP_ROW} read — no
     * helper needed).
     * <p>
     * In owner mode {@link #addToTotals} increments both the row count and the error count.
     * Use this when the helper is the sole caller of {@link #addToTotals} for the shared budget —
     * i.e. no separate path (such as a {@code ListCorruptionHandler}) calls
     * {@link SharedErrorBudget#addReaderBatch} independently. When another component already charges
     * the reader-side batch counts, use {@link #forSharedBudget} (adapter mode) instead, so rows
     * are not double-counted in the {@code max_error_ratio} denominator.
     */
    @Nullable
    public static ColumnarRowDropHelper forSharedBudgetOwner(@Nullable SharedErrorBudget budget) {
        return budget != null ? new ColumnarRowDropHelper(budget, true) : null;
    }

    /**
     * Drops every row of a read under {@code skip_row}, for a failure that concerns the whole file rather than a value
     * (a declared column the file stores under a type that cannot be read as declared). Charges the read's
     * {@code rows} as dropped against the same budget the per-batch path uses, once and without decoding them, and
     * fails the read with {@code reason} in the message when the budget is exceeded: warnings recorded before a throw
     * never reach the client, so the exception has to say why the rows were dropped.
     *
     * @param sharedBudget the read's shared budget, or {@code null} to use a private one for {@code policy}
     */
    public static void dropWholeRead(
        @Nullable SharedErrorBudget sharedBudget,
        ErrorPolicy policy,
        String fileLocation,
        long rows,
        String reason
    ) {
        SharedErrorBudget budget = sharedBudget != null ? sharedBudget : SharedErrorBudget.forPolicy(policy, fileLocation);
        assert budget != null : "a whole-read drop is a skip_row outcome, and skip_row always has a budget";
        budget.addReaderBatch(rows, rows);
        budget.checkBudget("dropped rows (" + reason + ")");
    }

    /**
     * Resets the per-batch state for a new batch of {@code positions} rows. Must be called before
     * any {@link #markFailed} calls for a new batch.
     */
    public void beginBatch(int positions) {
        this.batchSize = positions;
        this.failedCount = 0;
        if (failed == null || failed.length < positions) {
            failed = new boolean[positions];
        } else {
            Arrays.fill(failed, 0, positions, false);
        }
    }

    /**
     * Marks {@code position} as having a coercion failure in the current batch. Idempotent: calling
     * multiple times for the same position (failures in different columns for the same row) counts
     * as one dropped row.
     *
     * @throws IllegalStateException if {@code position} is outside the current batch, which means the
     *         caller reported a position in a coordinate space this helper does not share (see the
     *         "Coordinate spaces" note on the class). Checked unconditionally rather than asserted:
     *         {@link #failed} is reused and only ever grows, so an out-of-range position would land in
     *         a stale slot left by an earlier, larger batch and silently drop the wrong row.
     */
    public void markFailed(int position) {
        if (position < 0 || position >= batchSize) {
            throw new IllegalStateException("position [" + position + "] out of batch [0, " + batchSize + ")");
        }
        if (failed[position] == false) {
            failed[position] = true;
            failedCount++;
        }
    }

    /** Returns {@code true} if at least one position has been marked failed in the current batch. */
    public boolean hasFailures() {
        return failedCount > 0;
    }

    /** Number of distinct positions marked failed in the current batch. */
    public int failedCount() {
        return failedCount;
    }

    /**
     * Whether {@code position} was marked failed in the current batch. Lets a reader that pre-filters rows (late
     * materialization) remove failed rows from its survivor mask before it compacts, rather than via
     * {@link #filterBlocks}.
     */
    public boolean isFailed(int position) {
        return position >= 0 && position < batchSize && failed[position];
    }

    /**
     * Filters the blocks to retain only non-failed positions. Ownership of each block in {@code blocks}
     * is transferred to this method: each block is either closed (and replaced with a new filtered
     * block) or returned as-is if {@link #hasFailures()} is false.
     *
     * <p>Does NOT update cumulative error/row totals or check the budget; call
     * {@link #addToTotals} and {@link #checkBudget} separately.
     *
     * @param blocks block array whose elements are owned by this call (may contain {@code null} slots
     *               that the caller will fill with constant-null blocks afterwards)
     * @param blockFactory factory for replacement blocks (used when all rows are dropped)
     * @return the same array with each non-null block replaced by its filtered version;
     *         null slots are left unchanged
     */
    public Block[] filterBlocks(Block[] blocks, BlockFactory blockFactory) {
        if (failedCount == 0) {
            return blocks;
        }
        int survivorCount = batchSize - failedCount;
        try {
            if (survivorCount == 0) {
                for (int col = 0; col < blocks.length; col++) {
                    Block b = blocks[col];
                    if (b == null) {
                        continue;
                    }
                    // Clear the slot before closing: if newConstantNullBlock then trips the breaker, the catch below
                    // must not find (and re-close) the block we just released.
                    blocks[col] = null;
                    b.close();
                    blocks[col] = blockFactory.newConstantNullBlock(0);
                }
            } else {
                int[] survivors = buildSurvivorPositions(survivorCount);
                for (int col = 0; col < blocks.length; col++) {
                    Block b = blocks[col];
                    if (b == null) {
                        continue;
                    }
                    assert b.getPositionCount() == batchSize
                        : "block ["
                            + col
                            + "] has ["
                            + b.getPositionCount()
                            + "] positions but the batch was opened for ["
                            + batchSize
                            + "]; failure positions and survivor positions are in different coordinate spaces";
                    Block filtered = b.filter(false, survivors);
                    // Publish the replacement before releasing the original, so a throwing close() cannot strand
                    // the filtered block with no owner.
                    blocks[col] = filtered;
                    b.close();
                }
            }
        } catch (RuntimeException e) {
            // Null slots before closing so any re-close by the caller (e.g. Releasables.closeExpectNoException)
            // sees null and skips them, keeping "already released" off the suppressed list of the real error.
            for (int i = 0; i < blocks.length; i++) {
                Block b = blocks[i];
                if (b != null) {
                    blocks[i] = null;
                    try {
                        b.close();
                    } catch (RuntimeException closeEx) {
                        e.addSuppressed(closeEx);
                    }
                }
            }
            throw e;
        }
        return blocks;
    }

    /** The positions {@link #filterBlocks} keeps, ascending, for a caller that has to drop the same rows elsewhere. */
    public int[] survivorPositions() {
        return buildSurvivorPositions(batchSize - failedCount);
    }

    /**
     * Builds the sorted survivor-position array: indices in [0, {@link #batchSize}) where
     * {@code failed[i]} is false, in ascending order.
     */
    private int[] buildSurvivorPositions(int survivorCount) {
        int[] survivors = new int[survivorCount];
        int si = 0;
        for (int i = 0; i < batchSize; i++) {
            if (failed[i] == false) {
                survivors[si++] = i;
            }
        }
        return survivors;
    }

    /**
     * Updates cumulative error and row totals in the shared budget. Call once per batch after all
     * per-batch accounting is complete.
     * <p>
     * In owner mode ({@link #forPolicy} / {@link #forSharedBudgetOwner}), both {@code sourceRows}
     * and {@code errors} are charged to the budget. In adapter mode ({@link #forSharedBudget}),
     * only {@code errors} are charged — the source rows were already counted by the reader.
     *
     * @param sourceRows the number of source rows in the batch (before any coercion-failure filtering)
     * @param errors     the total number of dropped rows in this batch (may differ from
     *                   {@link #failedCount()} when predicate-column failures on the late-materialization
     *                   path are counted separately)
     */
    public void addToTotals(int sourceRows, int errors) {
        if (addsRows) {
            budget.addReaderBatch(sourceRows, errors);
        } else {
            budget.addErrors(errors);
        }
    }

    /**
     * Checks whether the error budget has been exceeded and throws a
     * {@link org.elasticsearch.xpack.esql.parser.ParsingException} (HTTP 400 — client-data problem)
     * if so. The exception is the only channel: a warning added just before the throw would never reach
     * the client, since driver warnings travel only with a successful response.
     */
    public void checkBudget() {
        budget.checkBudget("dropped rows");
    }
}
