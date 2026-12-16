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

import java.util.Arrays;
import java.util.BitSet;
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
 * Use: {@link #nextBatch}, then read {@link #rows} rows of the columns outside the list and filter them, then {@link #read}.
 */
final class ListExpander implements Releasable {

    static final String NULL_ELEMENTS_SUMMARY = "Expanded lists hold null elements; dropping them";

    /**
     * The output rows of one batch.
     *
     * @param children      one block per field of the plan, each with one position per output row
     * @param rows          for each output row, its position among the rows that were kept, or 0 when the batch continues a row
     * @param lastRowGoesOn whether the last kept row may go on in the next batch, so that its other columns are needed again
     */
    record Expanded(Block[] children, int[] rows, boolean lastRowGoesOn) implements Releasable {
        @Override
        public void close() {
            Releasables.close(children);
        }
    }

    /** One leaf of the element in this row group: its pages with the levels taken out, and the decoder that reads them. */
    private final class Child implements Releasable {
        private final String name;
        private final ChildPageReader pages;
        /** {@code null} when only the levels are read. */
        @Nullable
        private final PageColumnReader values;
        private final boolean mayFail;

        /** A child whose values are read. */
        Child(
            Field field,
            PageReader leafPages,
            boolean isReference,
            CircuitBreaker breaker,
            SkipWarnings coercion,
            Consumer<String> sink
        ) {
            ColumnInfo info = field.info();
            this.name = plan.column() + "." + field.name();
            this.pages = new ChildPageReader(leafPages, info.descriptor(), name, fileLocation, breaker, isReference ? plan : null);
            // No row ranges: they are file rows, and the positions of a child are entries.
            this.values = new PageColumnReader(pages, info.descriptor(), info, name, null, coercion, sink);
            this.mayFail = failedEntries != null && info.esqlType() != info.fileEsqlType();
            if (mayFail) {
                values.setFailedPositionSink(failedEntries::set);
            }
        }

        /** The reference when no child is read. */
        Child(PageReader leafPages, CircuitBreaker breaker) {
            this.name = plan.column();
            this.pages = new ChildPageReader(leafPages, plan.reference().descriptor(), name, fileLocation, breaker, plan);
            this.values = null;
            this.mayFail = false;
        }

        /** How many entries there are before the next page is needed; 0 after the last. Reads on over pages without any. */
        int entriesLeftInPage() {
            EntryBits starts = pages.rowStarts();
            try {
                while (starts.size() == 0) {
                    boolean more = values == null ? pages.readPage() != null : values.positionsLeftInPage() > 0;
                    if (more == false) {
                        return 0;
                    }
                }
            } catch (RuntimeException e) {
                throw readFailure(e);
            }
            return starts.size();
        }

        /** The values of {@code kept}, {@code null} for all entries; {@code null} when none is kept. */
        @Nullable
        Block read(@Nullable int[] kept, int keptEntries, BlockFactory blockFactory) {
            try {
                if (keptEntries == 0) {
                    values.skipRows(entries);
                    return null;
                }
                if (kept == null) {
                    return values.readBatch(entries, blockFactory);
                }
                if (mayFail) {
                    // Failures are reported by position in what is read, so read every entry.
                    return PageColumnReader.filterAndRelease(values.readBatch(entries, blockFactory), kept, keptEntries, blockFactory);
                }
                return values.readSurvivors(entries, blockFactory, kept, keptEntries);
            } catch (RuntimeException e) {
                throw readFailure(e);
            }
        }

        private RuntimeException readFailure(RuntimeException e) {
            return ParquetReadFailures.wrap(e, "Failed to read Parquet column [" + name + "] in file [" + fileLocation + "]");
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
    /** The entries of the current batch with a value that could not be converted. {@code null} when those are kept. */
    @Nullable
    private final BitSet failedEntries;

    /** One per field of the plan, {@code null} for a field that is not read. */
    private final Child[] children;
    /** The child that drives the batches: one of {@link #children}, or a leaf that is only read for its levels. */
    private final Child reference;

    private long rowsRead;

    /** The current batch. */
    private int entries;
    private int rows;
    private boolean continuesRow;
    private boolean rowMayContinue;
    private int removedEntries;
    private int failedElements;

    /** Whether the last row read was kept, and whether it has given an output row, or dropped a failed one, yet. */
    private boolean lastRowKept;
    private boolean lastRowGiven = true;

    /**
     * @param pages           the pages of a leaf in this row group
     * @param allPages        whether {@code pages} has every page. With a limit it has only the first ones, not as many entries
     *                        for each child, and the caller stops before they run out.
     * @param rowsInGroup     how many rows the file says the row group has
     * @param rowsBeforeGroup how many rows the file has before it, to name a row in a failure
     * @param dropsFailed     whether an element with a value that cannot be converted gives no row, rather than a null value
     */
    ListExpander(
        ExpansionPlan plan,
        Function<ColumnDescriptor, PageReader> pages,
        boolean allPages,
        long rowsInGroup,
        long rowsBeforeGroup,
        String fileLocation,
        CircuitBreaker breaker,
        boolean dropsFailed,
        @Nullable SkipWarnings coercionWarnings,
        SkipWarnings nullElementWarnings,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        this.plan = plan;
        this.fileLocation = fileLocation;
        this.rowsInGroup = rowsInGroup;
        this.rowsBeforeGroup = rowsBeforeGroup;
        this.nullElementWarnings = nullElementWarnings;
        this.failedEntries = dropsFailed ? new BitSet() : null;
        this.children = new Child[plan.fields().size()];
        Child reference = null;
        for (int slot = 0; slot < children.length; slot++) {
            Field field = plan.fields().get(slot);
            ColumnInfo info = field.info();
            if (info != null) {
                boolean isReference = info == plan.reference();
                PageReader leafPages = pages.apply(info.descriptor());
                children[slot] = new Child(field, leafPages, isReference, breaker, coercionWarnings, informationalWarningSink);
                reference = isReference ? children[slot] : reference;
            }
        }
        this.reference = reference != null ? reference : new Child(pages.apply(plan.reference().descriptor()), breaker);
        long expected = this.reference.pages.getTotalValueCount();
        for (Child child : children) {
            if (allPages && child != null && child.pages.getTotalValueCount() != expected) {
                throw malformed(
                    "[%s] has [%d] entries in the row group after row [%d] where [%s] has [%d]",
                    child.name,
                    child.pages.getTotalValueCount(),
                    rowsBeforeGroup,
                    this.reference.name,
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
        return rowMayContinue && lastRowKept && lastRowGiven == false;
    }

    /** How many file rows start in this batch: what to read of the columns outside the list. 0 when it continues a row. */
    int rows() {
        return rows;
    }

    /** Whether this batch holds more of the last batch's last row, and no other row. */
    boolean continuesRow() {
        return continuesRow;
    }

    /** How many entries of the batch last read were in rows that were not kept, null elements included. */
    int removedEntries() {
        return removedEntries;
    }

    /** How many elements of the kept rows last read were dropped for a value that could not be converted. */
    int failedElements() {
        return failedElements;
    }

    /**
     * Reads the children of the batch.
     *
     * @param keptRows  ascending positions, among the {@link #rows} of the batch, of the ones to keep. Not read when all or
     *                  none are kept. A batch that continues a row follows what was decided for the row.
     * @param keptCount how many rows are kept
     */
    Expanded read(@Nullable int[] keptRows, int keptCount, BlockFactory blockFactory) {
        if (entries == 0) {
            removedEntries = 0;
            failedElements = 0;
            lastRowGiven = true;
            return new Expanded(nullRow(blockFactory), new int[1], false);
        }
        boolean keepsAll = continuesRow ? lastRowKept : keptCount == rows;
        int[] rowOf = new int[entries];
        int[] kept = keepsAll ? null : new int[entries];
        int keptEntries = keepsAll ? allEntries(rowOf) : continuesRow ? 0 : entriesOf(keptRows, keptCount, kept, rowOf);
        removedEntries = entries - keptEntries;
        if (failedEntries != null) {
            failedEntries.clear();
        }
        Block[] blocks = new Block[children.length];
        boolean success = false;
        try {
            for (int slot = 0; slot < children.length; slot++) {
                if (children[slot] != null) {
                    blocks[slot] = children[slot].read(kept, keptEntries, blockFactory);
                    checkRowStarts(children[slot]);
                }
            }
            if (continuesRow == false) {
                lastRowKept = keepsAll || (keptCount > 0 && keptRows[keptCount - 1] == rows - 1);
                lastRowGiven = false;
            }
            failedElements = failedEntries == null ? 0 : failedAmong(kept, keptEntries);
            int length = keptEntries == 0 ? 0 : dropElements(blocks, kept, rowOf, keptEntries, blockFactory);
            for (int slot = 0; slot < blocks.length; slot++) {
                if (blocks[slot] == null) {
                    blocks[slot] = blockFactory.newConstantNullBlock(length);
                }
            }
            rowsRead += rows;
            for (Child child : children) {
                if (child != null && child != reference) {
                    child.pages.drop(entries);
                }
            }
            reference.pages.drop(entries);
            success = true;
            int[] outputRows = length == rowOf.length ? rowOf : Arrays.copyOf(rowOf, length);
            return new Expanded(blocks, outputRows, rowMayContinue && lastRowKept);
        } finally {
            if (success == false) {
                Releasables.close(blocks);
            }
        }
    }

    private int failedAmong(@Nullable int[] kept, int keptEntries) {
        if (kept == null || failedEntries.isEmpty()) {
            return failedEntries.cardinality();
        }
        int failed = 0;
        for (int i = 0; i < keptEntries; i++) {
            failed += failedEntries.get(kept[i]) ? 1 : 0;
        }
        return failed;
    }

    private Block[] nullRow(BlockFactory blockFactory) {
        Block[] blocks = new Block[children.length];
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

    private int allEntries(int[] rowOf) {
        if (continuesRow == false) {
            reference.pages.rowStarts().rowOfEach(rowOf, entries);
        }
        return entries;
    }

    private int entriesOf(int[] keptRows, int keptCount, int[] kept, int[] rowOf) {
        reference.pages.rowStarts().rowOfEach(rowOf, entries);
        int count = 0;
        int next = 0;
        for (int entry = 0; entry < entries; entry++) {
            int row = rowOf[entry];
            while (next < keptCount && keptRows[next] < row) {
                next++;
            }
            if (next == keptCount) {
                break;
            }
            if (keptRows[next] == row) {
                kept[count] = entry;
                rowOf[count++] = next;
            }
        }
        return count;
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
     * Takes out of the output the elements with a value that could not be converted, and the null elements, except one for a
     * row that has nothing else. They are rare, so the children are first read with them, which also shows whether a child has
     * a value where the reference has no element. A child without a value where the reference has an element reads as null.
     *
     * @param kept the entries the blocks hold, {@code null} for all
     * @return the number of output rows
     */
    private int dropElements(Block[] blocks, @Nullable int[] kept, int[] rowOf, int count, BlockFactory blockFactory) {
        checkNoValues(blocks, kept, count);
        EntryBits nullElement = reference.pages.nullElement();
        boolean hasNulls = nullElement != null && nullElement.nextSet(0, entries) < entries;
        if (hasNulls == false && failedElements == 0) {
            lastRowGiven = true;
            return count;
        }
        int[] output = new int[count];
        int length = 0;
        boolean dropped = false;
        boolean given = continuesRow && lastRowGiven;
        for (int i = 0; i < count; i++) {
            int entry = kept == null ? i : kept[i];
            if (i > 0 && rowOf[i] != rowOf[i - 1]) {
                if (given == false) {
                    output[length++] = i - 1;
                }
                given = false;
            }
            if (failedElements > 0 && failedEntries.get(entry)) {
                given = true;
                continue;
            }
            if (hasNulls && nullElement.get(entry)) {
                dropped = true;
                continue;
            }
            output[length++] = i;
            given = true;
        }
        // Only the batch's last row can go on, and only if it is kept is it the last one here.
        if (given == false && (rowMayContinue && lastRowKept) == false) {
            output[length++] = count - 1;
            given = true;
        }
        lastRowGiven = given;
        if (dropped) {
            nullElementWarnings.addOnce(ParquetColumnDecoding.nullListElementsMessage(plan.column()));
        }
        if (length < count) {
            for (int slot = 0; slot < blocks.length; slot++) {
                if (blocks[slot] != null) {
                    Block all = blocks[slot];
                    blocks[slot] = null;
                    blocks[slot] = PageColumnReader.filterAndRelease(all, output, length, blockFactory);
                }
            }
            for (int i = 0; i < length; i++) {
                rowOf[i] = rowOf[output[i]];
            }
        }
        return length;
    }

    private void checkNoValues(Block[] blocks, @Nullable int[] kept, int count) {
        EntryBits noElement = reference.pages.noElement();
        int position = 0;
        for (int entry = noElement.nextSet(0, entries); entry < entries; entry = noElement.nextSet(entry + 1, entries)) {
            if (kept == null) {
                checkNoValue(blocks, entry, entry);
                continue;
            }
            while (position < count && kept[position] < entry) {
                position++;
            }
            if (position < count && kept[position] == entry) {
                checkNoValue(blocks, position, entry);
            }
        }
    }

    private void checkNoValue(Block[] blocks, int position, int entry) {
        for (int slot = 0; slot < blocks.length; slot++) {
            if (blocks[slot] != null && blocks[slot].isNull(position) == false) {
                throw malformed(
                    "[%s] has a value in row [%d] where [%s] has no element",
                    children[slot].name,
                    rowsBeforeGroup + rowsRead + reference.pages.rowStarts().cardinality(entry + 1),
                    reference.name
                );
            }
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
        Releasables.close(children);
        if (reference.values == null) {
            reference.close();
        }
    }
}
