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

import java.nio.BufferUnderflowException;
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
     * @param rowsCharge    what {@code rows} is charged to the breaker, released with the batch
     */
    record Expanded(Block[] children, int[] rows, boolean lastRowGoesOn, Releasable rowsCharge) implements Releasable {
        @Override
        public void close() {
            Releasables.close(Releasables.wrap(children), rowsCharge);
        }
    }

    /** One leaf of the element in this row group, read for its levels. */
    private class Leaf implements Releasable {
        final String name;
        final ChildPageReader pages;

        Leaf(String name, ColumnDescriptor descriptor, PageReader pages, CircuitBreaker breaker, MissingElements missing) {
            this.name = name;
            this.pages = new ChildPageReader(pages, descriptor, name, fileLocation, breaker, missing);
        }

        /** Takes the levels out of the next page; {@code false} after the last. Nothing decodes the values of this leaf. */
        boolean readOn() {
            return pages.readPage() != null;
        }

        /**
         * How many entries are known and not read yet, after reading the next page when none is. Never a page beyond that:
         * the values of a page are decoded before the next one is read, so a batch ends where a page does. With none known
         * it reads on whatever the column's count says, so that a page with entries after the last one by the count is
         * refused.
         */
        int entriesKnown() {
            EntryBits starts = pages.rowStarts();
            try {
                while (starts.size() == 0) {
                    if (readOn() == false) {
                        break;
                    }
                }
            } catch (RuntimeException e) {
                throw readFailure(e);
            }
            if (starts.size() == 0 && pages.allPagesRead() == false) {
                throw endsEarly(this);
            }
            return starts.size();
        }

        RuntimeException readFailure(RuntimeException e) {
            // A decoder that runs off its buffer was given a page shorter than the page says: the file's fault, like bad levels.
            return pages.failure(
                e instanceof BufferUnderflowException ? new IllegalArgumentException("the page ends before its values", e) : e
            );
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
            PageReader pages,
            ColumnInfo info,
            CircuitBreaker breaker,
            @Nullable SkipWarnings coercion,
            @Nullable Consumer<String> sink
        ) {
            super(name, info.descriptor(), pages, breaker, MissingElements.of(plan, plan.structDefLevel(slot), breaker));
            this.slot = slot;
            // No row ranges: they are file rows, and the positions of a child are entries.
            this.values = PageColumnReader.ofListChild(this.pages, info.descriptor(), info, name, coercion, sink);
        }

        /** The decoder asks for the next page, which it does when it holds none: every entry of the one before was read. */
        @Override
        boolean readOn() {
            assert values.holdsPage() == false : name + " has values of a page that are not decoded";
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

    private static final String ROWS_LABEL = "parquet list rows";

    private final ExpansionPlan plan;
    private final CircuitBreaker breaker;
    private final String fileLocation;
    private final long rowsInGroup;
    private final long rowsBeforeGroup;
    private final int rowGroup;

    /** Every leaf that is read. */
    private final List<Leaf> leaves = new ArrayList<>();
    /** The leaves whose values are read. A field of the plan without one is null in every element. */
    private final List<Child> children = new ArrayList<>();
    /** The leaf that drives the batches. */
    private final Leaf reference;
    /** The leaves other than {@link #reference}, which are checked against it: children all, as it is a child when any is read. */
    private final List<Child> otherChildren;
    /** The child read for each field of the plan that has one. */
    private final Child[] childOf;

    private long rowsRead;

    /** The current batch. */
    private int entries;
    private int rows;
    private boolean continuesRow;
    private boolean rowMayContinue;
    /** Whether the last entry read is the one of a null or empty list, whose row then cannot go on. */
    private boolean lastEntryHasNoList;
    /** Whether a read failed after some child was decoded: the children no longer stand at the same entry. */
    private boolean readFailed;

    /**
     * @param pages           the pages of a leaf in this row group
     * @param rowsInGroup     how many rows the file says the row group has
     * @param rowsBeforeGroup how many rows the file has before it, to name a row in a failure
     * @param rowGroup        the place of the row group among those this read covers, from 0, to name it in a failure as the
     *                        reader of a list column does
     */
    ListExpander(
        ExpansionPlan plan,
        Function<ColumnDescriptor, PageReader> pages,
        long rowsInGroup,
        long rowsBeforeGroup,
        int rowGroup,
        String fileLocation,
        CircuitBreaker breaker,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        this.plan = plan;
        this.breaker = breaker;
        this.fileLocation = fileLocation;
        this.rowsInGroup = rowsInGroup;
        this.rowsBeforeGroup = rowsBeforeGroup;
        this.rowGroup = rowGroup;
        boolean success = false;
        this.childOf = new Child[plan.fields().size()];
        try {
            this.reference = readLeaves(pages, breaker, coercionWarnings, informationalWarningSink);
            this.otherChildren = children.stream().filter(child -> child != reference).toList();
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
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(leaves);
            }
        }
    }

    /** Fills {@link #leaves} and {@link #children}, and gives the leaf that drives the batches. */
    private Leaf readLeaves(
        Function<ColumnDescriptor, PageReader> pages,
        CircuitBreaker breaker,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        Leaf reference = null;
        for (int slot = 0; slot < plan.fields().size(); slot++) {
            Field field = plan.fields().get(slot);
            ColumnInfo info = field.info();
            if (info != null) {
                PageReader leafPages = pages.apply(info.descriptor());
                Child child = new Child(slot, field.name(), leafPages, info, breaker, coercionWarnings, informationalWarningSink);
                children.add(child);
                leaves.add(child);
                childOf[slot] = child;
                reference = info == plan.reference() ? child : reference;
            }
        }
        if (reference == null) {
            ColumnDescriptor leaf = plan.reference().descriptor();
            reference = new Leaf(plan.column(), leaf, pages.apply(leaf), breaker, MissingElements.of(plan, breaker));
            leaves.add(reference);
        }
        return reference;
    }

    /**
     * Moves to the next batch, of {@code maxEntries} entries or fewer; {@code false} after the last. It has fewer to end
     * where a row does, or where a page of the leaf that drives the batches does, since no page is read before the values
     * of the one before are decoded. A row is split over batches when it has more entries than that, or goes on in the
     * next page.
     */
    boolean nextBatch(int maxEntries) {
        assert maxEntries > 0;
        checkNoReadFailed();
        try {
            return advance(maxEntries);
        } catch (RuntimeException e) {
            readFailed = true;
            throw e;
        }
    }

    private boolean advance(int maxEntries) {
        // What is left of one page: where it ends before the batch is full, the batch is the smaller.
        int left = reference.entriesKnown();
        EntryBits starts = reference.pages.rowStarts();
        boolean startsRow = left == 0 || starts.get(0);
        if (rowsRead == 0 && startsRow == false) {
            throw startsInsideRow(reference.name);
        }
        if (left == 0) {
            checkAllRowsRead();
            return false;
        }
        continuesRow = startsRow == false;
        if (continuesRow && lastEntryHasNoList) {
            throw goesOnWithoutList(rowsBeforeGroup + rowsRead);
        }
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
        // At the end of a page that is not the last, the next page says whether the row goes on.
        rowMayContinue = count < left ? starts.get(count) == false : reference.pages.allPagesRead() == false;
        return true;
    }

    /**
     * Whether there is another batch. Reads on to the next page with entries, as the last pages can have none, and fails
     * after the last when the row group did not have the rows its metadata says.
     */
    boolean hasMore() {
        checkNoReadFailed();
        try {
            if (reference.entriesKnown() > 0) {
                return true;
            }
            checkAllRowsRead();
            return false;
        } catch (RuntimeException e) {
            readFailed = true;
            throw e;
        }
    }

    private void checkAllRowsRead() {
        // The reference read on to find no page left. A page that another leaf still has is past that leaf's count.
        for (Leaf leaf : otherChildren) {
            try {
                leaf.readOn();
            } catch (RuntimeException e) {
                throw leaf.readFailure(e);
            }
        }
        if (rowsRead != rowsInGroup) {
            throw malformed(
                "[%s] has [%d] rows in the row group after row [%d], which has [%d]",
                reference.name,
                rowsRead,
                rowsBeforeGroup,
                rowsInGroup
            );
        }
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
        checkNoReadFailed();
        long rowBytes = (long) entries * Integer.BYTES;
        Block[] blocks = new Block[plan.fields().size()];
        Releasable rowsCharge = Releasables.releaseOnce(() -> breaker.addWithoutBreaking(-rowBytes));
        boolean success = false;
        // Nothing is allocated between the charge and the try, so nothing can fail and keep the charge.
        breaker.addEstimateBytesAndMaybeBreak(rowBytes, ROWS_LABEL);
        try {
            int[] rowOf = new int[entries];
            if (continuesRow == false) {
                reference.pages.rowStarts().rowOfEach(rowOf, entries);
            }
            // Each child is checked as soon as it is read, so that a child that disagrees fails before the next is decoded.
            for (Child child : children) {
                blocks[child.slot] = child.read(blockFactory);
                if (child != reference) {
                    checkRowStarts(child);
                }
            }
            otherChildren.forEach(this::checkMissingElements);
            plan.sharedStructs().forEach(this::checkSharedStruct);
            checkListsWithoutElements();
            for (int slot = 0; slot < blocks.length; slot++) {
                if (blocks[slot] == null) {
                    blocks[slot] = blockFactory.newConstantNullBlock(entries);
                }
            }
            rowsRead += rows;
            for (Leaf leaf : leaves) {
                leaf.pages.drop(entries);
            }
            // Before the blocks are the caller's: an allocation that fails here still releases them.
            Expanded expanded = new Expanded(blocks, rowOf, rowMayContinue, rowsCharge);
            success = true;
            return expanded;
        } finally {
            if (success == false) {
                readFailed = true;
                Releasables.close(Releasables.wrap(blocks), rowsCharge);
            }
        }
    }

    private void checkRowStarts(Child child) {
        EntryBits expected = reference.pages.rowStarts();
        EntryBits starts = child.pages.rowStarts();
        if (rowsRead == 0 && starts.size() > 0 && starts.get(0) == false) {
            throw startsInsideRow(child.name);
        }
        // Its values were read for every entry of the batch, and each page read gives its entries their bits.
        if (starts.size() < entries) {
            throw endsEarly(child);
        }
        int same = starts.firstDifference(expected, entries);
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
     * A child that says something else than the reference of the list or its element at an entry: that one has an element
     * where the other has none, or that the list is null where the other has an empty one or a null element.
     */
    private void checkMissingElements(Child child) {
        MissingElements expected = reference.pages.missing();
        MissingElements missing = child.pages.missing();
        int entry = missing.firstDifference(expected, entries);
        if (entry == entries) {
            return;
        }
        long row = rowsBeforeGroup + rowsRead + reference.pages.rowStarts().cardinality(entry + 1);
        boolean childHasNone = missing.isMissing(entry);
        if (childHasNone == expected.isMissing(entry)) {
            throw malformed("[%s] and [%s] have no element in row [%d] for different reasons", child.name, reference.name, row);
        }
        throw malformed(
            "[%s] has no element in row [%d] where [%s] has one",
            childHasNone ? child.name : reference.name,
            row,
            childHasNone ? reference.name : child.name
        );
    }

    /**
     * Two children in one struct of the element that say something else of it, or of a struct around it, at an entry: that
     * one has the struct where the other has none. Both were compared with the reference at the list and its element.
     */
    private void checkSharedStruct(ExpansionPlan.SharedStruct shared) {
        Child first = childOf[shared.first()];
        Child second = childOf[shared.second()];
        int entry = first.pages.missing().firstDifferenceInStructs(second.pages.missing(), shared.defLevel(), entries);
        if (entry < entries) {
            throw malformed(
                "[%s] and [%s] say different things of the struct [%s] they are both in, in row [%d]",
                first.name,
                second.name,
                shared.name(),
                rowsBeforeGroup + rowsRead + reference.pages.rowStarts().cardinality(entry + 1)
            );
        }
    }

    /** A null or empty list has one entry, which starts its row, and the next entry starts another row. */
    private void checkListsWithoutElements() {
        EntryBits starts = reference.pages.rowStarts();
        EntryBits withoutList = reference.pages.missing().withoutList();
        // The entry after the last one read is not known yet: the next batch says whether it goes on in this row.
        int followed = Math.min(entries, starts.size() - 1);
        int goesOn = withoutList.firstSetWithout(starts, 1, followed);
        int entry = Math.min(withoutList.firstSetWithout(starts, 0, entries), goesOn < followed ? goesOn : entries);
        if (entry < entries) {
            throw goesOnWithoutList(rowsBeforeGroup + rowsRead + starts.cardinality(entry + 1));
        }
        lastEntryHasNoList = followed < entries && withoutList.get(entries - 1);
    }

    private IllegalArgumentException goesOnWithoutList(long row) {
        return malformed("[%s] has no list in row [%d] and goes on in it", reference.name, row);
    }

    /** A leaf whose pages hold fewer entries than its column says it has in the row group. */
    private IllegalArgumentException endsEarly(Leaf leaf) {
        return malformed(
            "the pages of [%s] end before the [%d] entries it has in the row group after row [%d]",
            leaf.name,
            leaf.pages.getTotalValueCount(),
            rowsBeforeGroup
        );
    }

    private void checkNoReadFailed() {
        if (readFailed) {
            throw new IllegalStateException("a read of [" + plan.column() + "] failed, so no more of it can be read");
        }
    }

    private IllegalArgumentException startsInsideRow(String name) {
        return malformed("[%s] starts the row group after row [%d] inside a row", name, rowsBeforeGroup);
    }

    private IllegalArgumentException malformed(String what, Object... args) {
        return new IllegalArgumentException(
            Strings.format("Malformed Parquet LIST column [%s] in file [%s] row group [%d]: ", plan.column(), fileLocation, rowGroup + 1)
                + Strings.format(what, args)
        );
    }

    @Override
    public void close() {
        Releasables.close(leaves);
    }
}
