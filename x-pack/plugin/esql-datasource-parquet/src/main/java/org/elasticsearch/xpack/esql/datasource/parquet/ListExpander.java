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
import org.elasticsearch.xpack.esql.datasource.parquet.ElementLeaves.Field;
import org.elasticsearch.xpack.esql.datasource.parquet.ElementLeaves.Plan;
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
 * flat column whose positions are entries. The leaf that drives the batches, {@link Plan#reference}, says how many entries
 * the next batch has and how many file rows they cover. The other children must start their rows at the same entries, or the
 * values of different elements would be paired; a file where they do not fails the read.
 * <p>
 * Use: {@link #nextBatch}, then read {@link #rows} rows of the columns outside the list and filter them, then {@link #read}.
 */
final class ListExpander implements Releasable {

    static final String NULL_ELEMENTS_SUMMARY = "Expanded lists hold null elements; dropping them";

    /** A child that is read; {@code slot} is its place in {@link Plan#fields}. */
    private record Child(int slot, String name, ChildPageReader pages, PageColumnReader values) {}

    /**
     * The output rows of one batch.
     *
     * @param children one block per field of the plan, each with one position per output row
     * @param rows     for each output row, its position among the rows that were kept, or 0 when the batch continues a row
     */
    record Expanded(Block[] children, int[] rows) implements Releasable {
        @Override
        public void close() {
            Releasables.close(children);
        }
    }

    private final Plan plan;
    private final String fileLocation;
    private final long rowsInGroup;
    private final long rowsBeforeGroup;
    private final SkipWarnings nullElementWarnings;

    private final List<Child> children = new ArrayList<>();
    private final String referenceName;
    private final ChildPageReader referencePages;
    /** Null when no child is read and only the reference's levels are. */
    @Nullable
    private final PageColumnReader referenceValues;

    private boolean started;
    private long rowsRead;

    /** The current batch. */
    private int entries;
    private int rows;
    private boolean continuesRow;
    private boolean rowMayContinue;
    private int removedEntries;

    /** Whether the last row read was kept, and whether it has given an output row yet. */
    private boolean lastRowKept;
    private boolean lastRowGiven = true;

    /**
     * @param pages           the pages of a leaf in this row group
     * @param allPages        whether {@code pages} has every page. With a limit it has only the first ones, not as many entries
     *                        for each child, and the caller stops before they run out.
     * @param rowsInGroup     how many rows the file says the row group has
     * @param rowsBeforeGroup how many rows the file has before it, to name a row in a failure
     */
    ListExpander(
        Plan plan,
        Function<ColumnDescriptor, PageReader> pages,
        boolean allPages,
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
        Child reference = null;
        for (int slot = 0; slot < plan.fields().size(); slot++) {
            Field field = plan.fields().get(slot);
            ColumnInfo info = field.info();
            if (info == null) {
                continue;
            }
            String name = plan.column() + "." + field.name();
            boolean isReference = info == plan.reference();
            ColumnDescriptor leaf = info.descriptor();
            ChildPageReader childPages = new ChildPageReader(
                pages.apply(leaf),
                leaf,
                name,
                fileLocation,
                breaker,
                isReference ? plan : null
            );
            // No row ranges: they are file rows, and the positions of a child are entries.
            PageColumnReader values = new PageColumnReader(childPages, leaf, info, name, null, coercionWarnings, informationalWarningSink);
            Child child = new Child(slot, name, childPages, values);
            children.add(child);
            if (isReference) {
                reference = child;
            }
        }
        if (reference == null) {
            ColumnDescriptor leaf = plan.reference().descriptor();
            this.referenceName = plan.column();
            this.referencePages = new ChildPageReader(pages.apply(leaf), leaf, plan.column(), fileLocation, breaker, plan);
            this.referenceValues = null;
        } else {
            this.referenceName = reference.name;
            this.referencePages = reference.pages;
            this.referenceValues = reference.values;
        }
        for (Child child : children) {
            if (allPages && child.pages.getTotalValueCount() != referencePages.getTotalValueCount()) {
                throw malformed(
                    "[%s] has [%d] entries in the row group after row [%d] where [%s] has [%d]",
                    child.name,
                    child.pages.getTotalValueCount(),
                    rowsBeforeGroup,
                    referenceName,
                    referencePages.getTotalValueCount()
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
        int left;
        try {
            left = entriesLeftInPage();
        } catch (RuntimeException e) {
            throw readFailure(e, referenceName);
        }
        EntryBits starts = referencePages.rowStarts();
        boolean startsRow = left == 0 || starts.get(0);
        if (started == false && startsRow == false) {
            throw startsInsideRow(referenceName);
        }
        if (startsRow && rowMayContinue && lastRowKept && lastRowGiven == false) {
            // The last row had nothing but null elements, and has now ended: it still gives one row.
            entries = 0;
            rows = 0;
            continuesRow = true;
            rowMayContinue = false;
            return true;
        }
        if (left == 0) {
            if (hasMore()) {
                throw malformed(
                    "[%s] has fewer than the [%d] entries declared for the row group after row [%d]",
                    referenceName,
                    referencePages.getTotalValueCount(),
                    rowsBeforeGroup
                );
            }
            if (rowsRead != rowsInGroup) {
                throw malformed(
                    "[%s] has [%d] rows in the row group after row [%d], which has [%d]",
                    referenceName,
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
                referenceName,
                rowsInGroup,
                rowsBeforeGroup
            );
        }
        rowMayContinue = count < left ? starts.get(count) == false : referencePages.allPagesRead() == false;
        return true;
    }

    /** Whether there may be another batch; reads nothing. */
    boolean hasMore() {
        return referencePages.rowStarts().size() > 0 || referencePages.allPagesRead() == false;
    }

    private int entriesLeftInPage() {
        EntryBits starts = referencePages.rowStarts();
        while (starts.size() == 0) {
            boolean more = referenceValues == null ? referencePages.readPage() != null : referenceValues.entriesLeftInPage() > 0;
            if (more == false) {
                return 0;
            }
        }
        return starts.size();
    }

    /** How many file rows start in this batch: what to read of the columns outside the list. 0 when it continues a row. */
    int rows() {
        return rows;
    }

    /** Whether this batch holds more of the last batch's last row, and no other row. */
    boolean continuesRow() {
        return continuesRow;
    }

    /**
     * Whether the last kept row may go on in the next batch, so that its other columns are needed again. Valid after
     * {@link #read}.
     */
    boolean needsLastRowAgain() {
        return rowMayContinue && lastRowKept;
    }

    /**
     * How many entries of the last batch were in rows that were not kept, null elements included. Valid after {@link #read}.
     */
    int removedEntries() {
        return removedEntries;
    }

    /**
     * Reads the children of the batch.
     *
     * @param keptRows  ascending positions, among the {@link #rows} of the batch, of the ones to keep. Not read when all or
     *                  none are kept. A batch that continues a row follows what was decided for the row.
     * @param keptCount how many rows are kept
     */
    Expanded read(@Nullable int[] keptRows, int keptCount, BlockFactory blockFactory) {
        started = true;
        if (entries == 0) {
            removedEntries = 0;
            lastRowGiven = true;
            return new Expanded(nullRow(blockFactory), new int[1]);
        }
        boolean keepsAll = continuesRow ? lastRowKept : keptCount == rows;
        int[] rowOf = new int[entries];
        int[] kept = keepsAll ? null : new int[entries];
        int keptEntries = keepsAll ? allEntries(rowOf) : continuesRow ? 0 : entriesOf(keptRows, keptCount, kept, rowOf);
        removedEntries = entries - keptEntries;
        Block[] blocks = new Block[plan.fields().size()];
        boolean success = false;
        try {
            for (Child child : children) {
                try {
                    if (keptEntries == 0) {
                        child.values.skipRows(entries);
                    } else if (keepsAll) {
                        blocks[child.slot] = child.values.readBatch(entries, blockFactory);
                    } else {
                        blocks[child.slot] = child.values.readSurvivors(entries, blockFactory, kept, keptEntries);
                    }
                } catch (RuntimeException e) {
                    throw readFailure(e, child.name);
                }
                checkRowStarts(child);
            }
            if (continuesRow == false) {
                lastRowKept = keepsAll || (keptCount > 0 && keptRows[keptCount - 1] == rows - 1);
                lastRowGiven = false;
            }
            int length = keptEntries;
            if (keptEntries > 0) {
                length = dropNullElements(blocks, kept, rowOf, keptEntries, blockFactory);
            }
            for (int slot = 0; slot < blocks.length; slot++) {
                if (blocks[slot] == null) {
                    blocks[slot] = blockFactory.newConstantNullBlock(length);
                }
            }
            rowsRead += rows;
            children.forEach(child -> child.pages.drop(entries));
            if (referenceValues == null) {
                referencePages.drop(entries);
            }
            success = true;
            return new Expanded(blocks, length == rowOf.length ? rowOf : Arrays.copyOf(rowOf, length));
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

    private int allEntries(int[] rowOf) {
        if (continuesRow == false) {
            referencePages.rowStarts().rowOfEach(rowOf, entries);
        }
        return entries;
    }

    private int entriesOf(int[] keptRows, int keptCount, int[] kept, int[] rowOf) {
        referencePages.rowStarts().rowOfEach(rowOf, entries);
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
        EntryBits reference = referencePages.rowStarts();
        EntryBits starts = child.pages.rowStarts();
        if (starts == reference) {
            return;
        }
        if (rowsRead == 0 && starts.size() > 0 && continuesRow == false && starts.get(0) == false) {
            throw startsInsideRow(child.name);
        }
        int same = starts.firstDifference(reference, Math.min(entries, starts.size()));
        if (same < entries) {
            throw malformed(
                "[%s] and [%s] have different numbers of elements in row [%d]",
                child.name,
                referenceName,
                rowsBeforeGroup + rowsRead + reference.cardinality(same)
            );
        }
    }

    /**
     * Takes the null elements out of the output, except one for a row that has nothing else. They are rare, so the children
     * are first read with them, which also shows whether a child has a value where the reference has no element. A child without a value
     * where the reference has an element reads as null.
     *
     * @param kept the entries the blocks hold, {@code null} for all
     * @return the number of output rows
     */
    private int dropNullElements(Block[] blocks, @Nullable int[] kept, int[] rowOf, int count, BlockFactory blockFactory) {
        checkNoValues(blocks, kept, count);
        EntryBits nullElement = referencePages.nullElement();
        if (nullElement == null || nullElement.nextSet(0, entries) == entries) {
            lastRowGiven |= lastRowKept;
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
            if (nullElement.get(entry)) {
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
        EntryBits noElement = referencePages.noElement();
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
        for (Child child : children) {
            if (blocks[child.slot].isNull(position) == false) {
                throw malformed(
                    "[%s] has a value in row [%d] where [%s] has no element",
                    child.name,
                    rowsBeforeGroup + rowsRead + referencePages.rowStarts().cardinality(entry + 1),
                    referenceName
                );
            }
        }
    }

    private RuntimeException readFailure(RuntimeException e, String name) {
        return ParquetReadFailures.wrap(e, "Failed to read Parquet column [" + name + "] in file [" + fileLocation + "]");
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
        for (Child child : children) {
            Releasables.close(child.values, child.pages);
        }
        if (referenceValues == null) {
            referencePages.close();
        }
    }
}
