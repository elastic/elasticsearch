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
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Reads the children of an expanded list in one row group: one output row per element, and one for a row whose list has none.
 * <p>
 * Each child has one entry per element in its own column, plus one for a null or empty list, so a child is decoded like a
 * flat column whose positions are entries. The leaf that drives the batches, {@link ExpansionPlan#reference}, says how many entries
 * the next batch has and how many file rows they cover. The other children must start their rows at the same entries, or the
 * values of different elements would be paired; a file where they do not fails the read.
 * <p>
 * Use: {@link #nextBatch}, then read {@link #rows} rows of the columns outside the list, then {@link #read}.
 */
final class ListExpander implements Releasable {

    static final String NULL_ELEMENTS_SUMMARY = "Expanded lists hold null elements; dropping them";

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

        Leaf(String name, ChildPageReader pages) {
            this.name = name;
            this.pages = pages;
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
            pages.close();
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
            ChildPageReader pages,
            ColumnInfo info,
            @Nullable SkipWarnings coercion,
            @Nullable Consumer<String> sink
        ) {
            super(name, pages);
            this.slot = slot;
            // No row ranges: they are file rows, and the positions of a child are entries.
            this.values = new PageColumnReader(pages, info.descriptor(), info, name, null, coercion, sink);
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
            Releasables.close(values, pages);
        }
    }

    private final ExpansionPlan plan;
    private final String fileLocation;
    private final long rowsInGroup;
    private final long rowsBeforeGroup;
    private final SkipWarnings nullElementWarnings;

    /** Every leaf that is read. */
    private final List<Leaf> leaves = new ArrayList<>();
    /** The leaves whose values are read. A field of the plan without one is null in every element. */
    private final List<Child> children = new ArrayList<>();
    /** The leaf that drives the batches. */
    private final Leaf reference;
    private final MissingElements missingElements;

    private long rowsRead;

    /** The current batch. */
    private int entries;
    private int rows;
    private boolean continuesRow;
    private boolean rowMayContinue;

    /** Whether the last row read has given an output row yet. */
    private boolean lastRowGiven = true;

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
        SkipWarnings nullElementWarnings,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        this.plan = plan;
        this.fileLocation = fileLocation;
        this.rowsInGroup = rowsInGroup;
        this.rowsBeforeGroup = rowsBeforeGroup;
        this.nullElementWarnings = nullElementWarnings;
        this.missingElements = MissingElements.of(plan, breaker);
        Leaf reference = null;
        for (int slot = 0; slot < plan.fields().size(); slot++) {
            Field field = plan.fields().get(slot);
            ColumnInfo info = field.info();
            if (info != null) {
                boolean isReference = info == plan.reference();
                ChildPageReader leafPages = new ChildPageReader(
                    pages.apply(info.descriptor()),
                    info.descriptor(),
                    field.name(),
                    fileLocation,
                    breaker,
                    isReference ? missingElements : ChildPageReader.DefinitionLevels.IGNORED
                );
                Child child = new Child(slot, field.name(), leafPages, info, coercionWarnings, informationalWarningSink);
                children.add(child);
                leaves.add(child);
                reference = isReference ? child : reference;
            }
        }
        if (reference == null) {
            ColumnDescriptor leaf = plan.reference().descriptor();
            String name = plan.column();
            reference = new Leaf(name, new ChildPageReader(pages.apply(leaf), leaf, name, fileLocation, breaker, missingElements));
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
        if (startsRow && lastRowOwesARow()) {
            entries = 0;
            rows = 0;
            continuesRow = true;
            rowMayContinue = false;
            return true;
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
        return reference.entriesLeftInPage() > 0 || lastRowOwesARow();
    }

    /** Whether the last row, if it has ended, had nothing but null elements: it still gives one row. */
    private boolean lastRowOwesARow() {
        return rowMayContinue && lastRowGiven == false;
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
        if (entries == 0) {
            lastRowGiven = true;
            return new Expanded(nullRow(blockFactory), new int[1], false);
        }
        int[] rowOf = new int[entries];
        if (continuesRow == false) {
            reference.pages.rowStarts().rowOfEach(rowOf, entries);
            lastRowGiven = false;
        }
        Block[] blocks = new Block[plan.fields().size()];
        boolean success = false;
        try {
            for (Child child : children) {
                blocks[child.slot] = child.read(blockFactory);
                checkRowStarts(child);
            }
            int length = dropNullElements(blocks, rowOf, blockFactory);
            for (int slot = 0; slot < blocks.length; slot++) {
                if (blocks[slot] == null) {
                    blocks[slot] = blockFactory.newConstantNullBlock(length);
                }
            }
            rowsRead += rows;
            if (missingElements.hasNullElement(entries)) {
                // Only now: a read that threw gave no answer, so there is nothing to warn of.
                nullElementWarnings.addOnce(ParquetColumnDecoding.nullListElementsMessage(plan.column()));
            }
            leaves.forEach(leaf -> leaf.pages.drop(entries));
            missingElements.drop(entries);
            success = true;
            return new Expanded(blocks, length == rowOf.length ? rowOf : Arrays.copyOf(rowOf, length), rowMayContinue);
        } finally {
            if (success == false) {
                Releasables.close(blocks);
            }
        }
    }

    private Block[] nullRow(BlockFactory blockFactory) {
        Block[] blocks = new Block[plan.fields().size()];
        boolean success = false;
        try {
            Arrays.setAll(blocks, i -> blockFactory.newConstantNullBlock(1));
            success = true;
            return blocks;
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

    /**
     * Takes the null elements out of the output, except one for a row that has nothing else. They are rare, so the children are
     * first read with them, which also shows whether a child has a value where the reference has no element. A child without a
     * value where the reference has an element reads as null.
     *
     * @return the number of output rows
     */
    private int dropNullElements(Block[] blocks, int[] rowOf, BlockFactory blockFactory) {
        checkNoValues(blocks);
        if (missingElements.hasNullElement(entries) == false) {
            lastRowGiven = true;
            return entries;
        }
        int[] output = new int[entries];
        int length = 0;
        boolean given = continuesRow && lastRowGiven;
        for (int entry = 0; entry < entries; entry++) {
            if (entry > 0 && rowOf[entry] != rowOf[entry - 1]) {
                if (given == false) {
                    output[length++] = entry - 1;
                }
                given = false;
            }
            if (missingElements.isNullElement(entry) == false) {
                output[length++] = entry;
                given = true;
            }
        }
        // Only the batch's last row can go on.
        if (given == false && rowMayContinue == false) {
            output[length++] = entries - 1;
            given = true;
        }
        lastRowGiven = given;
        if (length < entries) {
            for (Child child : children) {
                Block all = blocks[child.slot];
                blocks[child.slot] = null;
                blocks[child.slot] = PageColumnReader.filterAndRelease(all, output, length, blockFactory);
            }
            for (int i = 0; i < length; i++) {
                rowOf[i] = rowOf[output[i]];
            }
        }
        return length;
    }

    private void checkNoValues(Block[] blocks) {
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
        Releasables.close(Releasables.wrap(leaves), missingElements);
    }
}
