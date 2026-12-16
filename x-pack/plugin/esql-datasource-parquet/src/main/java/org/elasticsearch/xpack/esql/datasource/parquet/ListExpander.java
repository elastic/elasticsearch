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
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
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
     * @param removedEntries how many entries were in rows that were not kept, null elements included
     * @param failedElements how many elements of the kept rows were dropped for a value that could not be converted
     */
    record Expanded(Block[] children, int[] rows, boolean lastRowGoesOn, int removedEntries, int failedElements) implements Releasable {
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
    private class Child extends Leaf {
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

        /** The values of the kept entries of the batch; {@code null} when none is kept. */
        @Nullable
        Block read(KeptEntries kept, BlockFactory blockFactory) {
            try {
                if (kept.count == 0) {
                    values.skipRows(entries);
                    return null;
                }
                return kept.some == null
                    ? values.readBatch(entries, blockFactory)
                    : values.readSurvivors(entries, blockFactory, kept.some, kept.count);
            } catch (RuntimeException e) {
                throw readFailure(e);
            }
        }

        @Override
        public void close() {
            Releasables.close(values, pages);
        }
    }

    /**
     * A child whose values may fail to convert, in a read that drops their elements. It converts only the kept entries, so that
     * a value in another row neither warns nor fails.
     */
    private final class ConvertedChild extends Child {
        private final ColumnInfo info;
        private final SkipWarnings coercion;

        ConvertedChild(
            int slot,
            String name,
            ChildPageReader pages,
            ColumnInfo info,
            SkipWarnings coercion,
            @Nullable Consumer<String> sink
        ) {
            super(slot, name, pages, info.fileTyped(), coercion, sink);
            this.info = info;
            this.coercion = coercion;
        }

        @Override
        Block read(KeptEntries kept, BlockFactory blockFactory) {
            try (Block inFile = super.read(kept, blockFactory)) {
                return inFile == null
                    ? null
                    : DeclaredTypeCoercions.castBlock(
                        inFile,
                        info.fileEsqlType(),
                        info.esqlType(),
                        info.dateFormatter(),
                        blockFactory,
                        name,
                        coercion,
                        failed::set
                    );
            }
        }
    }

    /**
     * The entries of a batch that are in rows that are kept, in ascending order. One class with an array that can be absent, and
     * not one class for each of all, some and none: {@link #entry} is asked for every entry of a batch.
     */
    private static final class KeptEntries {
        static final KeptEntries NONE = new KeptEntries(new int[0], 0);

        /** {@code null} when every entry of the batch is kept. */
        @Nullable
        private final int[] some;
        private final int count;

        private KeptEntries(@Nullable int[] some, int count) {
            this.some = some;
            this.count = count;
        }

        static KeptEntries all(int entries) {
            return new KeptEntries(null, entries);
        }

        /** The {@code i}th kept entry, as its place in the batch. */
        int entry(int i) {
            return some == null ? i : some[i];
        }
    }

    private final ExpansionPlan plan;
    private final String fileLocation;
    private final long rowsInGroup;
    private final long rowsBeforeGroup;
    private final SkipWarnings nullElementWarnings;
    /** Which of the kept entries of the current batch have a value that could not be converted and are to be dropped. */
    private final BitSet failed = new BitSet();
    /** Whether the current batch left a null element of a kept row out. */
    private boolean nullElementDropped;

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
                boolean mayFail = DeclaredTypeCoercions.needsBlockCast(info.fileEsqlType(), info.esqlType(), info.dateFormatter() != null);
                Child child = dropsFailed && mayFail
                    ? new ConvertedChild(slot, field.name(), leafPages, info, coercionWarnings, informationalWarningSink)
                    : new Child(slot, field.name(), leafPages, info, coercionWarnings, informationalWarningSink);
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
            if (allPages && child.pages.getTotalValueCount() != expected) {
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

    /**
     * Reads the children of the batch.
     *
     * @param keptRows  ascending positions, among the {@link #rows} of the batch, of the ones to keep. Not read when all or
     *                  none are kept. A batch that continues a row follows what was decided for the row.
     * @param keptCount how many rows are kept
     */
    Expanded read(@Nullable int[] keptRows, int keptCount, BlockFactory blockFactory) {
        if (entries == 0) {
            lastRowGiven = true;
            return new Expanded(nullRow(blockFactory), new int[1], false, 0, 0);
        }
        boolean keepsAll = continuesRow ? lastRowKept : keptCount == rows;
        int[] rowOf = new int[entries];
        KeptEntries kept = keepsAll ? allEntries(rowOf) : continuesRow ? KeptEntries.NONE : entriesOf(keptRows, keptCount, rowOf);
        failed.clear();
        nullElementDropped = false;
        Block[] blocks = new Block[plan.fields().size()];
        boolean success = false;
        try {
            for (Child child : children) {
                blocks[child.slot] = child.read(kept, blockFactory);
                checkRowStarts(child);
            }
            if (continuesRow == false) {
                lastRowKept = keepsAll || (keptCount > 0 && keptRows[keptCount - 1] == rows - 1);
                lastRowGiven = false;
            }
            int length = kept.count == 0 ? 0 : dropElements(blocks, kept, rowOf, blockFactory);
            for (int slot = 0; slot < blocks.length; slot++) {
                if (blocks[slot] == null) {
                    blocks[slot] = blockFactory.newConstantNullBlock(length);
                }
            }
            rowsRead += rows;
            if (nullElementDropped) {
                // Only now: a read that threw gave no answer, so there is nothing to warn of.
                nullElementWarnings.addOnce(ParquetColumnDecoding.nullListElementsMessage(plan.column()));
            }
            leaves.forEach(leaf -> leaf.pages.drop(entries));
            missingElements.drop(entries);
            success = true;
            int[] outputRows = length == rowOf.length ? rowOf : Arrays.copyOf(rowOf, length);
            return new Expanded(blocks, outputRows, rowMayContinue && lastRowKept, entries - kept.count, failed.cardinality());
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

    /** Every entry of the batch, and in {@code rowOf} the row of each. */
    private KeptEntries allEntries(int[] rowOf) {
        if (continuesRow == false) {
            reference.pages.rowStarts().rowOfEach(rowOf, entries);
        }
        return KeptEntries.all(entries);
    }

    /** The entries of the rows in {@code keptRows}, and in {@code rowOf} for each of them its row's place among those. */
    private KeptEntries entriesOf(int[] keptRows, int keptCount, int[] rowOf) {
        reference.pages.rowStarts().rowOfEach(rowOf, entries);
        int[] kept = new int[entries];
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
        return new KeptEntries(kept, count);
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
     * row that has only null elements. They are rare, so the children are first read with them, which also shows whether a
     * child has a value where the reference has no element. A child without a value where the reference has an element reads
     * as null.
     *
     * @param kept the entries the blocks hold
     * @return the number of output rows
     */
    private int dropElements(Block[] blocks, KeptEntries kept, int[] rowOf, BlockFactory blockFactory) {
        int count = kept.count;
        checkNoValues(blocks, kept);
        boolean hasNulls = missingElements.hasNullElement(entries);
        if (hasNulls == false && failed.isEmpty()) {
            lastRowGiven = true;
            return count;
        }
        int[] output = new int[count];
        int length = 0;
        boolean dropped = false;
        boolean given = continuesRow && lastRowGiven;
        for (int i = 0; i < count; i++) {
            int entry = kept.entry(i);
            if (i > 0 && rowOf[i] != rowOf[i - 1]) {
                if (given == false) {
                    output[length++] = i - 1;
                }
                given = false;
            }
            if (failed.get(i)) {
                given = true;
                continue;
            }
            if (hasNulls && missingElements.isNullElement(entry)) {
                dropped = true;
                continue;
            }
            output[length++] = i;
            given = true;
        }
        // Only the batch's last row can go on, and then only if it was kept.
        if (given == false && (rowMayContinue && lastRowKept) == false) {
            output[length++] = count - 1;
            given = true;
        }
        lastRowGiven = given;
        nullElementDropped = dropped;
        if (length < count) {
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

    private void checkNoValues(Block[] blocks, KeptEntries kept) {
        int position = 0;
        int entry = missingElements.nextMissing(0, entries);
        while (entry < entries) {
            while (position < kept.count && kept.entry(position) < entry) {
                position++;
            }
            if (position < kept.count && kept.entry(position) == entry) {
                checkNoValue(blocks, position, entry);
            }
            entry = missingElements.nextMissing(entry + 1, entries);
        }
    }

    private void checkNoValue(Block[] blocks, int position, int entry) {
        for (Child child : children) {
            if (blocks[child.slot].isNull(position) == false) {
                throw malformed(
                    "[%s] has a value in row [%d] where [%s] has no element",
                    child.name,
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
        Releasables.close(Releasables.wrap(leaves), missingElements);
    }
}
