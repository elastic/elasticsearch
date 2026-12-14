/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorProducer;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnarRowDropHelper;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Wraps a format reader's page iterator and runs each page through a {@link ColumnMapping}
 * so the file's local-schema pages emerge in the query's output shape. {@link ColumnMapping}
 * owns the null-filling and casting; this iterator drives the loop and (when configured)
 * appends a synthetic {@code _rowPosition} block in the trailing slot so deferred extraction
 * continues to work after schema reconciliation.
 *
 * <h2>{@link BlockFactory} threading contract</h2>
 * This iterator runs on the producer side of {@link AsyncExternalSourceBuffer} (the generic /
 * external-source pool thread that drains pages from the format reader), <em>not</em> on the
 * driver thread that later consumes them. Callers must therefore pass a {@link BlockFactory}
 * that is safe to use off-driver — the operator's {@link ProducerMemory#blockFactory()}, whose
 * thread-safe reserve wraps the request-level breaker — so the null-fill and cast allocations are
 * charged correctly from any thread. Passing a
 * driver-local factory backed by {@link org.elasticsearch.compute.data.LocalCircuitBreaker}
 * trips its single-thread assertion in debug builds and races with the driver loop's
 * reserved-bytes accounting in production (assertions stripped); see
 * {@link VirtualColumnIterator} for the same contract on the {@code _file.*} path.
 *
 * <h2>{@link ColumnExtractorProducer} forwarding</h2>
 * The adapter unconditionally declares the {@link ColumnExtractorProducer} capability and forwards
 * {@link #createColumnExtractor(Consumer)} / {@link #setExtractorId(int)} to its delegate. Whether those
 * calls actually succeed depends on the delegate: a non-producer delegate makes
 * {@code instanceof ColumnExtractorProducer} a necessary-but-not-sufficient guard at consumer
 * sites — the dispatch into the delegate fails loud (see {@link #innerProducer()}). The only
 * consumer is the deferred-extraction wiring in
 * {@code AsyncExternalSourceOperatorFactory#wrapWithEncoderIfNeeded}, which only reaches this
 * iterator when the factory has already arranged for {@code _rowPosition} (and therefore a
 * producer-capable delegate) on the read path.
 */
final class SchemaAdaptingIterator implements CloseableIterator<Page>, ColumnExtractorProducer {

    private final CloseableIterator<Page> delegate;
    private final ColumnMapping mapping;
    private final BlockFactory blockFactory;
    /**
     * Index in the delegate's input page of the synthetic
     * {@link ColumnExtractor#ROW_POSITION_COLUMN}, or {@code -1} when the file is not emitting it.
     * When non-negative, the adapter copies the block as-is into the trailing slot of the output
     * page so deferred extraction continues to work after schema reconciliation.
     */
    private final int rowPositionInputIndex;
    /**
     * File-side ES|QL type per reader-emitted block, in reader-natural (projected) order, or
     * {@code null} when no caller cares to disambiguate. Used exclusively by
     * {@link ColumnMapping#mapPage(Page, BlockFactory, DataType[], String[], SkipWarnings)} to
     * tell apart {@code LongBlock} sources (DATETIME / DATE_NANOS / LONG share one block class)
     * when casting to KEYWORD.
     */
    @Nullable
    private final DataType[] perFileColumnTypes;
    /** Where reconciliation-cast and absent-column warnings are delivered. */
    @Nullable
    private final Consumer<String> informationalWarningSink;
    /** Output column name per mapping slot; names the column in per-value cast warnings. */
    private final String[] outputColumnNames;
    /**
     * Expected element type per output slot, derived from the output schema at construction.
     * Used to detect block-type mismatches (e.g. {@code IntBlock} where the plan expects
     * {@code LongBlock}) before they reach a consumer that casts and throws a bare
     * {@link ClassCastException} naming no column.
     */
    private final ElementType[] expectedElementTypes;
    /** Per output slot, whether it carries packed element fields rather than the column's values. */
    private final boolean[] elementColumn;
    /**
     * Lazily-created sink for per-value reconciliation-cast failures, shared by every page of
     * this iterator so the warning cap is per file read. Mirrors the readers' declared-coercion
     * sinks (e.g. {@code ParquetColumnIterator#coercionWarnings()}) so a value that cannot be
     * represented at the unified type warns and nulls identically to one that cannot be coerced
     * to a declared type.
     */
    private SkipWarnings castWarnings;
    /**
     * Non-null when the error policy is {@link org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy.Mode#SKIP_ROW}.
     * Accumulates per-page failure positions reported by {@link ColumnMapping#mapPage} so that failed rows are
     * filtered from the output rather than null-filled.
     * <p>
     * Receives {@link ColumnarRowDropHelper#forSharedBudget(SharedErrorBudget)} when a
     * {@link org.elasticsearch.xpack.esql.datasources.spi.SharedErrorBudget} was created for this
     * read in {@code AsyncExternalSourceOperatorFactory}, so adapter drops and reader drops count
     * against the same {@code max_errors} / {@code max_error_ratio} budget.
     * <p>
     * Known gap: under {@code FAIL_FAST}, this field is always {@code null} (
     * {@link org.elasticsearch.xpack.esql.datasources.spi.SharedErrorBudget#forPolicy} returns {@code null} for
     * non-{@code SKIP_ROW} modes), so a reconciliation-cast failure still null-fills the cell rather than aborting.
     * Fixing fail-fast at the adapter layer is a follow-up.
     */
    @Nullable
    private final ColumnarRowDropHelper dropHelper;
    /**
     * Deferred sink for absent-declared-column informational warnings. Non-null when the mapping
     * has at least one {@code -1} slot that has not yet been warned about. Emitted lazily on the
     * first call to {@link #adaptPage} so that splits whose row groups are pruned to zero rows by
     * predicate statistics (no data returned) do not trigger warnings for a column that never
     * affected the result. Set to {@code null} once warnings have been emitted.
     */
    @Nullable
    private Consumer<String> pendingAbsentColumnWarningSink;
    /**
     * Output column names for slots with a {@code -1} mapping (absent from the file) that warrant
     * a user-visible informational warning. Computed at construction alongside
     * {@link #pendingAbsentColumnWarningSink}; emptied after warnings are emitted.
     */
    @Nullable
    private String[] pendingAbsentColumnNames;

    private SkipWarnings castWarnings() {
        if (castWarnings == null) {
            // A drop helper exists exactly when the policy skips the row, which is then what happens to it.
            castWarnings = new SkipWarnings(
                dropHelper != null
                    ? "Some values cannot be read as the merged column type; skipping their rows"
                    : "Some values cannot be read as the merged column type; returning null",
                "Some values cannot be read as the merged column type; " + SkipWarnings.REMOVED_FROM_MULTI_VALUE_OUTCOME,
                informationalWarningSink
            );
        }
        return castWarnings;
    }

    SchemaAdaptingIterator(
        CloseableIterator<Page> delegate,
        List<DatasetField> outputSchema,
        ColumnMapping mapping,
        BlockFactory blockFactory
    ) {
        this(delegate, outputSchema, mapping, blockFactory, -1, null);
    }

    SchemaAdaptingIterator(
        CloseableIterator<Page> delegate,
        List<DatasetField> outputSchema,
        ColumnMapping mapping,
        BlockFactory blockFactory,
        int rowPositionInputIndex
    ) {
        this(delegate, outputSchema, mapping, blockFactory, rowPositionInputIndex, null);
    }

    SchemaAdaptingIterator(
        CloseableIterator<Page> delegate,
        List<DatasetField> outputSchema,
        ColumnMapping mapping,
        BlockFactory blockFactory,
        int rowPositionInputIndex,
        @Nullable DataType[] perFileColumnTypes
    ) {
        this(delegate, outputSchema, mapping, blockFactory, rowPositionInputIndex, perFileColumnTypes, null);
    }

    SchemaAdaptingIterator(
        CloseableIterator<Page> delegate,
        List<DatasetField> outputSchema,
        ColumnMapping mapping,
        BlockFactory blockFactory,
        int rowPositionInputIndex,
        @Nullable DataType[] perFileColumnTypes,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        this(delegate, outputSchema, mapping, blockFactory, rowPositionInputIndex, perFileColumnTypes, informationalWarningSink, null);
    }

    SchemaAdaptingIterator(
        CloseableIterator<Page> delegate,
        List<DatasetField> outputSchema,
        ColumnMapping mapping,
        BlockFactory blockFactory,
        int rowPositionInputIndex,
        @Nullable DataType[] perFileColumnTypes,
        @Nullable Consumer<String> informationalWarningSink,
        @Nullable ColumnarRowDropHelper dropHelper
    ) {
        this(
            delegate,
            outputSchema,
            mapping,
            blockFactory,
            rowPositionInputIndex,
            perFileColumnTypes,
            informationalWarningSink,
            dropHelper,
            Set.of()
        );
    }

    /**
     * @param elementColumns the output columns the reader was asked to read element fields into: their block is the
     *                       {@code COMPOSITE} block {@code NestedElements} describes, or a null block for a file without the
     *                       column, whatever the column's declared type, and is passed through as it is
     */
    SchemaAdaptingIterator(
        CloseableIterator<Page> delegate,
        List<DatasetField> outputSchema,
        ColumnMapping mapping,
        BlockFactory blockFactory,
        int rowPositionInputIndex,
        @Nullable DataType[] perFileColumnTypes,
        @Nullable Consumer<String> informationalWarningSink,
        @Nullable ColumnarRowDropHelper dropHelper,
        Set<String> elementColumns
    ) {
        if (outputSchema.size() != mapping.width()) {
            throw new IllegalArgumentException(
                "output schema size ["
                    + outputSchema.size()
                    + "] does not match mapping width ["
                    + mapping.width()
                    + "]; callers must narrow attributes to data columns only"
                    + " (exclude partition columns before constructing this iterator)"
            );
        }
        this.delegate = delegate;
        this.mapping = mapping;
        this.blockFactory = blockFactory;
        this.rowPositionInputIndex = rowPositionInputIndex;
        this.perFileColumnTypes = perFileColumnTypes;
        this.informationalWarningSink = informationalWarningSink;
        this.dropHelper = dropHelper;
        this.outputColumnNames = outputSchema.stream().map(DatasetField::name).toArray(String[]::new);
        this.expectedElementTypes = new ElementType[outputSchema.size()];
        this.elementColumn = new boolean[outputSchema.size()];
        for (int i = 0; i < outputSchema.size(); i++) {
            elementColumn[i] = elementColumns.contains(outputColumnNames[i]);
            if (elementColumn[i] && mapping.cast(i) != null) {
                // A cast reads the block as the column's own values, which the element block is not.
                throw new IllegalArgumentException(
                    "cannot read the elements of [" + outputColumnNames[i] + "]: a file holds it as [" + mapping.cast(i) + "] values"
                );
            }
            // The element block's type is not the column's: DeclaredTypeCoercions has no type for it.
            expectedElementTypes[i] = elementColumn[i]
                ? ElementType.COMPOSITE
                : DeclaredTypeCoercions.elementTypeFor(outputSchema.get(i).dataType());
        }
        // Defer absent-column warnings to first adaptPage: splits whose row groups are entirely
        // pruned by predicate statistics return zero rows, so warning at construction time would
        // mislead the user about a column that never affected the result.
        if (informationalWarningSink != null) {
            List<String> toWarn = null;
            for (int i = 0; i < mapping.width(); i++) {
                if (mapping.localIndex(i) == -1 && elementColumn[i] == false) {
                    DataType dt = outputSchema.get(i).dataType();
                    if (dt != DataType.NULL && dt != DataType.UNSUPPORTED) {
                        if (toWarn == null) {
                            toWarn = new ArrayList<>();
                        }
                        toWarn.add(outputColumnNames[i]);
                    }
                }
            }
            if (toWarn != null) {
                this.pendingAbsentColumnNames = toWarn.toArray(String[]::new);
                this.pendingAbsentColumnWarningSink = informationalWarningSink;
            }
        }
    }

    @Override
    public boolean hasNext() {
        return delegate.hasNext();
    }

    /**
     * Forward the async-ready signal so the producer-loop drain parks (rather than blocking in a
     * parser-backed {@code hasNext()}) across the inter-chunk gap. Without this the default
     * immediately-done {@link CloseableIterator#waitForReady()} would swallow the delegate's real
     * signal — the multi-file text-read deadlock.
     */
    @Override
    public SubscribableListener<Void> waitForReady() {
        return delegate.waitForReady();
    }

    @Override
    public boolean isExhausted() {
        return delegate.isExhausted();
    }

    @Override
    public void revokeOvershootOnPark() {
        delegate.revokeOvershootOnPark();
    }

    @Override
    public Page tryAdvance() {
        Page filePage = delegate.tryAdvance();
        return filePage != null ? adaptPage(filePage) : null;
    }

    @Override
    public Page next() {
        if (delegate.hasNext() == false) {
            throw new NoSuchElementException();
        }
        return adaptPage(delegate.next());
    }

    private Page adaptPage(Page filePage) {
        // Fast path: identity mapping with no row-position channel to append — the file page is
        // already in the correct shape. Validate types in-place and return without mapPage's
        // per-block incRef/alloc overhead (O(columns) atomics saved per page on wide schemas).
        // emitAbsentColumnWarningsOnce is inside the guard so filePage is released if it throws.
        if (mapping.isIdentity() && rowPositionInputIndex < 0) {
            try {
                validateOutputTypes(filePage);
                // Emit only after validation: if the page has wrong types the query fails hard;
                // emitting an absent-column warning alongside a fatal error implies partial success.
                emitAbsentColumnWarningsOnce();
            } catch (Exception e) {
                filePage.releaseBlocks();
                throw e;
            }
            return filePage;
        }
        // Non-identity path: filePage is always released in the outer finally. schemaAdapted is
        // tracked separately in the drop-filter path (schemaReleased) and the rowPos path
        // (schemaAdaptedReleased) to avoid a double-release when it is decomposed before new Page() throws.
        try {
            // Emit before mapPage: both share the per-source informational budget, and a page of distinct cast
            // failures could otherwise spend it all and leave only the overflow marker where the absent-column
            // notice should be. The cost is one extra notice on a query that then fails validation.
            emitAbsentColumnWarningsOnce();
            int originalPositions = filePage.getPositionCount();
            if (dropHelper != null) {
                dropHelper.beginBatch(originalPositions);
            }
            Page schemaAdapted = mapping.mapPage(filePage, blockFactory, perFileColumnTypes, outputColumnNames, castWarnings(), dropHelper);
            try {
                validateOutputTypes(schemaAdapted);
            } catch (Exception e) {
                schemaAdapted.releaseBlocks();
                throw e;
            }
            if (dropHelper != null) {
                int dropped = dropHelper.failedCount();
                if (dropped > 0) {
                    // Drop-filter path: build a combined block array (schema + optional row-position),
                    // filter out failed rows, and return the filtered page. The row-position block is
                    // included here so its count stays consistent with the filtered schema blocks.
                    int schemaWidth = schemaAdapted.getBlockCount();
                    boolean hasRowPos = rowPositionInputIndex >= 0;
                    int totalWidth = hasRowPos ? schemaWidth + 1 : schemaWidth;
                    Block[] filtered = new Block[totalWidth];
                    boolean schemaReleased = false;
                    try {
                        for (int i = 0; i < schemaWidth; i++) {
                            filtered[i] = schemaAdapted.getBlock(i);
                            filtered[i].incRef();
                        }
                        if (hasRowPos) {
                            filtered[schemaWidth] = filePage.getBlock(rowPositionInputIndex);
                            filtered[schemaWidth].incRef();
                        }
                        schemaAdapted.releaseBlocks();
                        schemaReleased = true;
                        filtered = dropHelper.filterBlocks(filtered, blockFactory);
                        dropHelper.addToTotals(originalPositions, dropped);
                        dropHelper.checkBudget();
                        return new Page(originalPositions - dropped, filtered);
                    } catch (Throwable e) {
                        Releasables.closeExpectNoException(filtered);
                        if (schemaReleased == false) {
                            schemaAdapted.releaseBlocks();
                        }
                        if (e instanceof RuntimeException r) throw r;
                        if (e instanceof Error err) throw err;
                        throw new RuntimeException("Failed to filter dropped rows", e);
                    }
                }
                // No failures this page: update row totals only. addToTotals with zero errors
                // cannot trip the budget (error count is unchanged), so checkBudget is elided.
                dropHelper.addToTotals(originalPositions, 0);
            }
            if (rowPositionInputIndex < 0) {
                return schemaAdapted;
            }
            int width = schemaAdapted.getBlockCount();
            Block[] withRowPos = new Block[width + 1];
            boolean schemaAdaptedReleased = false;
            try {
                for (int i = 0; i < width; i++) {
                    Block b = schemaAdapted.getBlock(i);
                    b.incRef();
                    withRowPos[i] = b;
                }
                Block rowPos = filePage.getBlock(rowPositionInputIndex);
                rowPos.incRef();
                withRowPos[width] = rowPos;
                int positions = schemaAdapted.getPositionCount();
                schemaAdapted.releaseBlocks();
                schemaAdaptedReleased = true;
                return new Page(positions, withRowPos);
            } catch (Throwable e) {
                Releasables.closeExpectNoException(withRowPos);
                if (schemaAdaptedReleased == false) {
                    schemaAdapted.releaseBlocks();
                }
                if (e instanceof RuntimeException r) {
                    throw r;
                }
                if (e instanceof Error err) {
                    throw err;
                }
                throw new RuntimeException("Failed to adapt page", e);
            }
        } finally {
            filePage.releaseBlocks();
        }
    }

    private void emitAbsentColumnWarningsOnce() {
        Consumer<String> sink = pendingAbsentColumnWarningSink;
        if (sink == null) {
            return;
        }
        pendingAbsentColumnWarningSink = null;
        String[] names = pendingAbsentColumnNames;
        pendingAbsentColumnNames = null;
        for (String name : names) {
            sink.accept(SkipWarnings.absentColumnMessage(name));
        }
    }

    /**
     * Validates that every output block's element type matches the plan's declared type.
     * {@link ElementType#NULL} (constant-null block) is exempt — it is valid for any declared type
     * and is the normal representation of a missing column or an all-null column.
     * The row-position channel is not part of {@code schemaAdapted} (it is appended after), so no
     * special exemption is needed for it here.
     */
    private void validateOutputTypes(Page schemaAdapted) {
        if (schemaAdapted.getBlockCount() != expectedElementTypes.length) {
            throw new IllegalStateException(
                "mapping produced ["
                    + schemaAdapted.getBlockCount()
                    + "] blocks but plan expects ["
                    + expectedElementTypes.length
                    + "] columns"
            );
        }
        for (int i = 0; i < expectedElementTypes.length; i++) {
            ElementType actual = schemaAdapted.getBlock(i).elementType();
            if (elementColumn[i]) {
                checkElementBlock(outputColumnNames[i], actual, schemaAdapted.getPositionCount(), mapping.localIndex(i) == -1);
                continue;
            }
            if (actual != ElementType.NULL && actual != expectedElementTypes[i]) {
                throw new IllegalStateException(
                    "column ["
                        + outputColumnNames[i]
                        + "]: reader emitted block of element type ["
                        + actual
                        + "] but plan expects ["
                        + expectedElementTypes[i]
                        + "]"
                );
            }
        }
    }

    /**
     * A null block in an element column reads as rows without elements. That is right for a file without the column, which
     * the mapping or the reader fills, and for a batch with no rows; for a file that has the column it means the reader
     * dropped the request, and expanding it would return one null row per parent instead of the elements.
     *
     * @param mayBeAbsent whether the file may lack the column, so that a null block is its fill rather than a dropped request
     */
    static void checkElementBlock(String column, ElementType actual, int positions, boolean mayBeAbsent) {
        if (actual == ElementType.COMPOSITE || (actual == ElementType.NULL && (positions == 0 || mayBeAbsent))) {
            return;
        }
        throw new IllegalStateException(
            "column [" + column + "]: reader emitted block of element type [" + actual + "] but its elements were requested"
        );
    }

    /**
     * Checks the element columns of each page as {@link #checkElementBlock} does, for a read whose pages are not adapted
     * because they already have the query's shape. Returns {@code pages} itself when none of {@code pageColumns} is an
     * element column, so a read without an element request has no wrapper.
     *
     * @param pageColumns the column of each page's blocks, in block order
     * @param fileSchema  the schema the reader was pinned to; {@code null} when the reader infers it, so the file may lack
     *                    any column and an element column may come back as its null fill
     */
    static CloseableIterator<Page> checkingElementBlocks(
        CloseableIterator<Page> pages,
        @Nullable List<String> pageColumns,
        Set<String> elementColumns,
        @Nullable List<DatasetField> fileSchema
    ) {
        if (elementColumns.isEmpty() || pageColumns == null) {
            return pages;
        }
        boolean any = false;
        boolean[] check = new boolean[pageColumns.size()];
        boolean[] mayBeAbsent = new boolean[pageColumns.size()];
        for (int i = 0; i < check.length; i++) {
            String name = pageColumns.get(i);
            check[i] = elementColumns.contains(name);
            mayBeAbsent[i] = fileSchema == null || fileSchema.stream().noneMatch(f -> f.name().equals(name));
            any |= check[i];
        }
        return any ? new ElementBlockCheckingIterator(pages, pageColumns, check, mayBeAbsent) : pages;
    }

    /** Passes pages through, checking each element column's block; forwards the async and producer calls as this class does. */
    private static final class ElementBlockCheckingIterator implements CloseableIterator<Page>, ColumnExtractorProducer {
        private final CloseableIterator<Page> delegate;
        private final List<String> pageColumns;
        private final boolean[] check;
        private final boolean[] mayBeAbsent;

        ElementBlockCheckingIterator(CloseableIterator<Page> delegate, List<String> pageColumns, boolean[] check, boolean[] mayBeAbsent) {
            this.delegate = delegate;
            this.pageColumns = pageColumns;
            this.check = check;
            this.mayBeAbsent = mayBeAbsent;
        }

        private Page check(Page page) {
            try {
                for (int i = 0; i < check.length; i++) {
                    if (check[i]) {
                        ElementType actual = page.getBlock(i).elementType();
                        checkElementBlock(pageColumns.get(i), actual, page.getPositionCount(), mayBeAbsent[i]);
                    }
                }
            } catch (RuntimeException e) {
                page.releaseBlocks();
                throw e;
            }
            return page;
        }

        @Override
        public boolean hasNext() {
            return delegate.hasNext();
        }

        @Override
        public Page next() {
            return check(delegate.next());
        }

        @Override
        public Page tryAdvance() {
            Page page = delegate.tryAdvance();
            return page != null ? check(page) : null;
        }

        @Override
        public SubscribableListener<Void> waitForReady() {
            return delegate.waitForReady();
        }

        @Override
        public boolean isExhausted() {
            return delegate.isExhausted();
        }

        @Override
        public void revokeOvershootOnPark() {
            delegate.revokeOvershootOnPark();
        }

        @Override
        public ColumnExtractor createColumnExtractor(@Nullable Consumer<String> driverThreadWarningSink) throws IOException {
            return producer(delegate).createColumnExtractor(driverThreadWarningSink);
        }

        @Override
        public void setExtractorId(int id) {
            producer(delegate).setExtractorId(id);
        }

        @Override
        public void close() {
            try {
                delegate.close();
            } catch (Exception e) {
                throw new RuntimeException("Failed to close delegate iterator", e);
            }
        }
    }

    @Override
    public ColumnExtractor createColumnExtractor(@Nullable Consumer<String> driverThreadWarningSink) throws IOException {
        return innerProducer().createColumnExtractor(driverThreadWarningSink);
    }

    @Override
    public void setExtractorId(int id) {
        innerProducer().setExtractorId(id);
    }

    /**
     * Pass-through capability: the producer is the inner iterator that owns the row-group scope
     * and pre-encodes {@code _rowPosition}. If the wrapped iterator is not a producer, deferred
     * extraction was wired to a reader that does not support it — fail loudly so callers don't
     * silently lose data.
     */
    private ColumnExtractorProducer innerProducer() {
        return producer(delegate);
    }

    private static ColumnExtractorProducer producer(CloseableIterator<Page> delegate) {
        if (delegate instanceof ColumnExtractorProducer producer) {
            return producer;
        }
        throw new IllegalStateException(
            "deferred extraction requested but underlying iterator [" + delegate.getClass().getName() + "] is not a ColumnExtractorProducer"
        );
    }

    @Override
    public void close() {
        try {
            delegate.close();
        } catch (Exception e) {
            throw new RuntimeException("Failed to close delegate iterator", e);
        }
    }
}
