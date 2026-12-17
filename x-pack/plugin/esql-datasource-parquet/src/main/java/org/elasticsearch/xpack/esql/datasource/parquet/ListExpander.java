/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.PageReader;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Strings;
import org.elasticsearch.xpack.esql.datasource.parquet.ExpansionPlan.Field;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Reads the children of an expanded list in one row group: one output row per entry of the list. An entry is an element, null
 * ones included, or the one placeholder of a null or empty list, which gives a row with null children.
 * <p>
 * Each child has one position per entry in its own column, so a child is decoded like a flat column. The leaf that drives the
 * batches, {@link ExpansionPlan#reference}, says how many entries the next batch has and how many file rows they cover. The
 * other children must start their rows at the same entries and have no element at the same entries, or the values of
 * different elements would be paired; a file where they do not fails the read.
 * <p>
 * Use: {@link #nextBatch}, then read {@link #rows} rows of the columns outside the list, then {@link #read}.
 */
final class ListExpander implements Releasable {

    /**
     * The output rows of one batch.
     *
     * @param children      one block per field of the plan, each with one position per output row
     * @param rows          for each output row, its position among the rows that start in the batch, or 0 when the batch continues a row
     * @param lastRowGoesOn whether the last row may go on in the next batch, so that its other columns are needed again
     */
    record Expanded(Block[] children, int[] rows, boolean lastRowGoesOn) implements Releasable {
        @Override
        public void close() {
            Releasables.close(children);
        }
    }

    /** One leaf of the element in this row group, read for its levels. */
    private class Leaf implements Releasable {
        final String name;
        final ChildPageReader pages;
        /** Where this leaf says the list has no element. */
        final MissingElements missing;

        Leaf(String name, ColumnDescriptor descriptor, PageReader pages, CircuitBreaker breaker) {
            this.name = name;
            this.missing = MissingElements.of(plan, breaker);
            this.pages = new ChildPageReader(pages, descriptor, name, fileLocation, breaker, missing);
        }

        /** Takes the levels out of the next page; {@code false} after the last. */
        boolean readPage() {
            return pages.readPage() != null;
        }

        /** How many entries there are before the next page is needed; 0 after the last. Reads on over pages without any. */
        int entriesLeftInPage() {
            EntryBits starts = pages.rowStarts();
            try {
                while (starts.size() == 0) {
                    if (readPage() == false) {
                        return 0;
                    }
                }
            } catch (RuntimeException e) {
                throw readFailure(e);
            }
            return starts.size();
        }

        RuntimeException readFailure(RuntimeException e) {
            return ParquetReadFailures.wrap(e, "Failed to read Parquet column [" + name + "] in file [" + fileLocation + "]");
        }

        @Override
        public void close() {
            Releasables.close(pages, missing);
        }
    }

    /** A leaf whose values are read too. */
    private final class Child extends Leaf {
        /** Its place among the fields of the plan. */
        private final int slot;
        private final PageColumnReader values;

        Child(
            int slot,
            String name,
            PageReader pages,
            ColumnInfo info,
            CircuitBreaker breaker,
            @Nullable SkipWarnings coercion,
            @Nullable Consumer<String> sink
        ) {
            super(name, info.descriptor(), pages, breaker);
            this.slot = slot;
            // No row ranges: they are file rows, and the positions of a child are entries.
            this.values = PageColumnReader.ofListChild(this.pages, info.descriptor(), info, name, coercion, sink);
        }

        /** The decoder holds the page, so it asks for the next one. */
        @Override
        boolean readPage() {
            return values.positionsLeftInPage() > 0;
        }

        Block read(BlockFactory blockFactory) {
            try {
                return values.readBatch(entries, blockFactory);
            } catch (RuntimeException e) {
                throw readFailure(e);
            }
        }

        @Override
        public void close() {
            Releasables.close(values, super::close);
        }
    }

    private final ExpansionPlan plan;
    private final String fileLocation;
    private final long rowsInGroup;
    private final long rowsBeforeGroup;

    /** Every leaf that is read. */
    private final List<Leaf> leaves = new ArrayList<>();
    /** The leaves whose values are read. A field of the plan without one is null in every element. */
    private final List<Child> children = new ArrayList<>();
    /** The leaf that drives the batches. */
    private final Leaf reference;

    private long rowsRead;

    /** The current batch. */
    private int entries;
    private int rows;
    private boolean continuesRow;
    private boolean rowMayContinue;

    /**
     * @param pages           the pages of a leaf in this row group
     * @param rowsInGroup     how many rows the file says the row group has
     * @param rowsBeforeGroup how many rows the file has before it, to name a row in a failure
     */
    ListExpander(
        ExpansionPlan plan,
        Function<ColumnDescriptor, PageReader> pages,
        long rowsInGroup,
        long rowsBeforeGroup,
        String fileLocation,
        CircuitBreaker breaker,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        this.plan = plan;
        this.fileLocation = fileLocation;
        this.rowsInGroup = rowsInGroup;
        this.rowsBeforeGroup = rowsBeforeGroup;
        Leaf reference = null;
        for (int slot = 0; slot < plan.fields().size(); slot++) {
            Field field = plan.fields().get(slot);
            ColumnInfo info = field.info();
            if (info != null) {
                PageReader leafPages = pages.apply(info.descriptor());
                Child child = new Child(slot, field.name(), leafPages, info, breaker, coercionWarnings, informationalWarningSink);
                children.add(child);
                leaves.add(child);
                reference = info == plan.reference() ? child : reference;
            }
        }
        if (reference == null) {
            ColumnDescriptor leaf = plan.reference().descriptor();
            reference = new Leaf(plan.column(), leaf, pages.apply(leaf), breaker);
            leaves.add(reference);
        }
        this.reference = reference;
        long expected = reference.pages.getTotalValueCount();
        for (Leaf child : leaves) {
            if (child.pages.getTotalValueCount() != expected) {
                throw malformed(
                    "[%s] has [%d] entries in the row group after row [%d] where [%s] has [%d]",
                    child.name,
                    child.pages.getTotalValueCount(),
                    rowsBeforeGroup,
                    reference.name,
                    expected
                );
            }
        }
    }

    /**
     * Moves to the next batch, of at most {@code maxEntries} entries; {@code false} after the last. A row is split over
     * batches only when it has more entries than that, or when it goes on in the next page.
     */
    boolean nextBatch(int maxEntries) {
        assert maxEntries > 0;
        int left = reference.entriesLeftInPage();
        EntryBits starts = reference.pages.rowStarts();
        boolean startsRow = left == 0 || starts.get(0);
        if (rowsRead == 0 && startsRow == false) {
            throw startsInsideRow(reference.name);
        }
        if (left == 0) {
            if (rowsRead != rowsInGroup) {
                throw malformed(
                    "[%s] has [%d] rows in the row group after row [%d], which has [%d]",
                    reference.name,
                    rowsRead,
                    rowsBeforeGroup,
                    rowsInGroup
                );
            }
            return false;
        }
        continuesRow = startsRow == false;
        int count = Math.min(maxEntries, left);
        if (continuesRow) {
            count = starts.nextSet(0, count);
        } else if (count < left && starts.get(count) == false) {
            int lastStart = starts.lastSetBefore(count);
            if (lastStart > 0) {
                count = lastStart;
            }
        }
        entries = count;
        rows = starts.cardinality(count);
        if (rowsRead + rows > rowsInGroup) {
            throw malformed(
                "[%s] has more than the [%d] rows of the row group after row [%d]",
                reference.name,
                rowsInGroup,
                rowsBeforeGroup
            );
        }
        rowMayContinue = count < left ? starts.get(count) == false : reference.pages.allPagesRead() == false;
        return true;
    }

    /** Whether there is another batch. Reads on to the next page with entries, as the last pages can have none. */
    boolean hasMore() {
        return reference.entriesLeftInPage() > 0;
    }

    /** How many file rows start in this batch: what to read of the columns outside the list. 0 when it continues a row. */
    int rows() {
        return rows;
    }

    /** Whether this batch holds more of the last batch's last row, and no other row. */
    boolean continuesRow() {
        return continuesRow;
    }

    /** Reads the children of the batch. */
    Expanded read(BlockFactory blockFactory) {
        int[] rowOf = new int[entries];
        if (continuesRow == false) {
            reference.pages.rowStarts().rowOfEach(rowOf, entries);
        }
        Block[] blocks = new Block[plan.fields().size()];
        boolean success = false;
        try {
            for (Child child : children) {
                blocks[child.slot] = child.read(blockFactory);
                checkRowStarts(child);
            }
            checkNoValues(blocks);
            children.forEach(this::checkMissingElements);
            for (int slot = 0; slot < blocks.length; slot++) {
                if (blocks[slot] == null) {
                    blocks[slot] = blockFactory.newConstantNullBlock(entries);
                }
            }
            rowsRead += rows;
            for (Leaf leaf : leaves) {
                leaf.pages.drop(entries);
                leaf.missing.drop(entries);
            }
            success = true;
            return new Expanded(blocks, rowOf, rowMayContinue);
        } finally {
            if (success == false) {
                Releasables.close(blocks);
            }
        }
    }

    private void checkRowStarts(Child child) {
        if (child == reference) {
            return;
        }
        EntryBits expected = reference.pages.rowStarts();
        EntryBits starts = child.pages.rowStarts();
        if (rowsRead == 0 && starts.size() > 0 && starts.get(0) == false) {
            throw startsInsideRow(child.name);
        }
        int same = starts.firstDifference(expected, Math.min(entries, starts.size()));
        if (same < entries) {
            throw malformed(
                "[%s] and [%s] have different numbers of elements in row [%d]",
                child.name,
                reference.name,
                rowsBeforeGroup + rowsRead + expected.cardinality(same)
            );
        }
    }

    /** A child has no value where the reference has no element: in a null or empty list, or in a null element. */
    private void checkNoValues(Block[] blocks) {
        MissingElements missingElements = reference.missing;
        int entry = missingElements.nextMissing(0, entries);
        while (entry < entries) {
            for (Child child : children) {
                if (blocks[child.slot].isNull(entry) == false) {
                    throw malformed(
                        "[%s] has a value in row [%d] where [%s] has no element",
                        child.name,
                        rowsBeforeGroup + rowsRead + reference.pages.rowStarts().cardinality(entry + 1),
                        reference.name
                    );
                }
            }
            entry = missingElements.nextMissing(entry + 1, entries);
        }
    }

    /** A child that says an entry has no element where the reference has one, or the other way round, with a null in both. */
    private void checkMissingElements(Child child) {
        int entry = child.missing.firstDifference(reference.missing, entries);
        if (entry < entries) {
            boolean childHasNone = child.missing.isMissing(entry);
            throw malformed(
                "[%s] has no element in row [%d] where [%s] has one",
                childHasNone ? child.name : reference.name,
                rowsBeforeGroup + rowsRead + reference.pages.rowStarts().cardinality(entry + 1),
                childHasNone ? reference.name : child.name
            );
        }
    }

    private IllegalArgumentException startsInsideRow(String name) {
        return malformed("[%s] starts the row group after row [%d] inside a row", name, rowsBeforeGroup);
    }

    private IllegalArgumentException malformed(String what, Object... args) {
        return new IllegalArgumentException(
            Strings.format("Malformed Parquet LIST column [%s] in file [%s]: ", plan.column(), fileLocation) + Strings.format(what, args)
        );
    }

    @Override
    public void close() {
        Releasables.close(leaves);
    }
}
