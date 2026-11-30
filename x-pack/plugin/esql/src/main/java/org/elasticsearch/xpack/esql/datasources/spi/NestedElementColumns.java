/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * The layout in which a {@link NestedRead}'s elements travel beside the rows they belong to, one position per row, and
 * the two directions between it and element grain: {@link #fold} builds it from one block per leaf with one position
 * per element, and {@link Cursor} walks it back, element by element.
 * <p>
 * For a read of {@code n} leaves the layout is {@link #blocks blocks(n)} blocks:
 * <ul>
 *     <li><b>elements</b>, an {@link IntBlock}: the row's number of elements. A null position and {@code 0} both mean
 *     the row has none: an empty list, a null list, or a list whose every element is null.</li>
 *     <li>per leaf, in request order, <b>values</b>: a block of the leaf's type holding every value the leaf has across
 *     the row's elements, in element order; a null position when there is none.</li>
 *     <li>then <b>counts</b>, an {@link IntBlock}: one int per element, the number of values that element contributes,
 *     {@code 0} for a null leaf, {@code 1} for a value, more for a list inside the element. A null position means one
 *     value per element, and is only valid when the row's values number exactly its elements; a reader that has no
 *     value for some element writes the counts out, so a leaf that is null on every element is a null values position
 *     beside explicit zero counts. A null position on a row without elements is the only valid one there.</li>
 * </ul>
 * A multivalue cannot hold a null, which is why the counts are needed to bind values back to their elements. The
 * {@link Cursor} checks the counts against the values on every row and throws rather than guess, and reads through the
 * {@link Block} API only, so a block an operator rebuilt in another form (a constant-null block as a typed one, a vector
 * as a block) reads the same.
 */
public final class NestedElementColumns {
    private NestedElementColumns() {}

    /** The blocks the layout takes for {@code leaves} leaves: the element counts, then a values and a counts block per leaf. */
    public static int blocks(int leaves) {
        if (leaves < 0) {
            throw new IllegalArgumentException("negative leaf count [" + leaves + "]");
        }
        return 1 + 2 * leaves;
    }

    /**
     * Builds the layout of {@code rows} rows from element grain. The caller keeps ownership of its arguments and owns the
     * returned blocks.
     *
     * @param elementParents per element, the row it belongs to: in {@code [0, rows)} and non-decreasing
     * @param elementValues  per leaf, one position per element: null for an element without a value, a multivalue for a
     *                       list inside the element
     */
    public static Block[] fold(IntVector elementParents, Block[] elementValues, int rows, BlockFactory blockFactory) {
        int elementCount = elementParents.getPositionCount();
        for (Block values : elementValues) {
            if (values.getPositionCount() != elementCount) {
                throw new IllegalArgumentException(
                    "a leaf has [" + values.getPositionCount() + "] positions for [" + elementCount + "] elements"
                );
            }
        }
        int[] rowEnds = rowEnds(elementParents, rows);
        Block[] folded = new Block[blocks(elementValues.length)];
        try {
            folded[0] = foldElements(rowEnds, blockFactory);
            for (int l = 0; l < elementValues.length; l++) {
                folded[1 + 2 * l] = foldValues(elementValues[l], rowEnds, blockFactory);
                folded[2 + 2 * l] = foldCounts(elementValues[l], rowEnds, blockFactory);
            }
            return folded;
        } catch (RuntimeException e) {
            Releasables.closeExpectNoException(folded);
            throw e;
        }
    }

    /** Per row, the index after its last element. */
    private static int[] rowEnds(IntVector elementParents, int rows) {
        int[] ends = new int[rows];
        int row = 0;
        int previous = 0;
        for (int e = 0; e < elementParents.getPositionCount(); e++) {
            int parent = elementParents.getInt(e);
            if (parent < previous || parent >= rows) {
                throw new IllegalArgumentException(
                    "element [" + e + "] belongs to row [" + parent + "], out of order or outside [0, " + rows + ")"
                );
            }
            while (row < parent) {
                ends[row++] = e;
            }
            previous = parent;
        }
        while (row < rows) {
            ends[row++] = elementParents.getPositionCount();
        }
        return ends;
    }

    private static Block foldElements(int[] rowEnds, BlockFactory blockFactory) {
        try (IntVector.FixedBuilder builder = blockFactory.newIntVectorFixedBuilder(rowEnds.length)) {
            int start = 0;
            for (int end : rowEnds) {
                builder.appendInt(end - start);
                start = end;
            }
            return builder.build().asBlock();
        }
    }

    private static Block foldValues(Block elementValues, int[] rowEnds, BlockFactory blockFactory) {
        try (Block.Builder builder = elementValues.elementType().newBlockBuilder(rowEnds.length, blockFactory)) {
            int start = 0;
            for (int end : rowEnds) {
                int values = 0;
                for (int e = start; e < end; e++) {
                    values += positionValueCount(elementValues, e);
                }
                if (values == 0) {
                    builder.appendNull();
                } else {
                    builder.beginPositionEntry();
                    for (int e = start; e < end; e++) {
                        int count = positionValueCount(elementValues, e);
                        if (count > 0) {
                            copyValues(elementValues, elementValues.getFirstValueIndex(e), count, builder);
                        }
                    }
                    builder.endPositionEntry();
                }
                start = end;
            }
            return builder.build();
        }
    }

    private static Block foldCounts(Block elementValues, int[] rowEnds, BlockFactory blockFactory) {
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(rowEnds.length)) {
            int start = 0;
            for (int end : rowEnds) {
                boolean onePerElement = true;
                for (int e = start; e < end && onePerElement; e++) {
                    onePerElement = positionValueCount(elementValues, e) == 1;
                }
                // A row without elements has nothing to count, and a row of one value per element needs no counts
                if (onePerElement) {
                    builder.appendNull();
                } else {
                    builder.beginPositionEntry();
                    for (int e = start; e < end; e++) {
                        builder.appendInt(positionValueCount(elementValues, e));
                    }
                    builder.endPositionEntry();
                }
                start = end;
            }
            return builder.build();
        }
    }

    private static int positionValueCount(Block block, int position) {
        return block.isNull(position) ? 0 : block.getValueCount(position);
    }

    /** Appends values {@code [first, first + count)} of {@code source} to the open position of {@code builder}. */
    private static void copyValues(Block source, int first, int count, Block.Builder builder) {
        int end = first + count;
        switch (source.elementType()) {
            case BOOLEAN -> {
                BooleanBlock from = (BooleanBlock) source;
                BooleanBlock.Builder to = (BooleanBlock.Builder) builder;
                for (int i = first; i < end; i++) {
                    to.appendBoolean(from.getBoolean(i));
                }
            }
            case INT -> {
                IntBlock from = (IntBlock) source;
                IntBlock.Builder to = (IntBlock.Builder) builder;
                for (int i = first; i < end; i++) {
                    to.appendInt(from.getInt(i));
                }
            }
            case LONG -> {
                LongBlock from = (LongBlock) source;
                LongBlock.Builder to = (LongBlock.Builder) builder;
                for (int i = first; i < end; i++) {
                    to.appendLong(from.getLong(i));
                }
            }
            case FLOAT -> {
                FloatBlock from = (FloatBlock) source;
                FloatBlock.Builder to = (FloatBlock.Builder) builder;
                for (int i = first; i < end; i++) {
                    to.appendFloat(from.getFloat(i));
                }
            }
            case DOUBLE -> {
                DoubleBlock from = (DoubleBlock) source;
                DoubleBlock.Builder to = (DoubleBlock.Builder) builder;
                for (int i = first; i < end; i++) {
                    to.appendDouble(from.getDouble(i));
                }
            }
            case BYTES_REF -> {
                BytesRefBlock from = (BytesRefBlock) source;
                BytesRefBlock.Builder to = (BytesRefBlock.Builder) builder;
                BytesRef scratch = new BytesRef();
                for (int i = first; i < end; i++) {
                    to.appendBytesRef(from.getBytesRef(i, scratch));
                }
            }
            default -> throw new IllegalArgumentException("a nested leaf cannot be of element type [" + source.elementType() + "]");
        }
    }

    /**
     * Walks the layout element by element: {@link #row} positions it on a row, then for each of that row's elements
     * {@link #valueCount} and {@link #appendElement} read a leaf's values and {@link #nextElement} moves on. Holds no
     * references of its own: the blocks stay the caller's.
     */
    public static final class Cursor {
        private final Block elements;
        private final Block[] values;
        private final Block[] counts;
        /** Per leaf, the index of the current element's first value. */
        private final int[] nextValue;
        private int row = -1;
        private int rowElements;
        private int element;

        /**
         * @param blocks the page's blocks
         * @param offset where the layout starts in {@code blocks}
         * @param leaves the number of leaves the layout holds
         */
        public Cursor(Block[] blocks, int offset, int leaves) {
            if (offset < 0 || offset + blocks(leaves) > blocks.length) {
                throw new IllegalArgumentException(
                    "a layout of [" + leaves + "] leaves at [" + offset + "] does not fit in [" + blocks.length + "] blocks"
                );
            }
            this.elements = blocks[offset];
            this.values = new Block[leaves];
            this.counts = new Block[leaves];
            for (int l = 0; l < leaves; l++) {
                values[l] = blocks[offset + 1 + 2 * l];
                counts[l] = blocks[offset + 2 + 2 * l];
            }
            this.nextValue = new int[leaves];
        }

        /**
         * Positions the cursor on the first element of {@code row} and returns how many elements the row has.
         *
         * @throws IllegalStateException when a leaf's counts and values disagree on the row
         */
        public int row(int row) {
            this.row = row;
            this.element = 0;
            this.rowElements = elementCount(row);
            for (int l = 0; l < values.length; l++) {
                int valueCount = positionValueCount(values[l], row);
                nextValue[l] = valueCount == 0 ? 0 : values[l].getFirstValueIndex(row);
                if (counts[l].isNull(row)) {
                    if (valueCount != rowElements) {
                        throw inconsistent(l, valueCount + " values for " + rowElements + " elements without counts");
                    }
                    continue;
                }
                if (counts[l].getValueCount(row) != rowElements) {
                    throw inconsistent(l, counts[l].getValueCount(row) + " counts for " + rowElements + " elements");
                }
                IntBlock leafCounts = (IntBlock) counts[l];
                int first = leafCounts.getFirstValueIndex(row);
                long sum = 0;
                for (int e = 0; e < rowElements; e++) {
                    int count = leafCounts.getInt(first + e);
                    if (count < 0) {
                        throw inconsistent(l, "a negative count");
                    }
                    sum += count;
                }
                if (sum != valueCount) {
                    throw inconsistent(l, "counts summing to " + sum + " for " + valueCount + " values");
                }
            }
            return rowElements;
        }

        private int elementCount(int row) {
            if (elements.isNull(row)) {
                return 0;
            }
            if (elements.getValueCount(row) != 1) {
                throw new IllegalStateException("row [" + row + "] has [" + elements.getValueCount(row) + "] element counts");
            }
            IntBlock block = (IntBlock) elements;
            int count = block.getInt(block.getFirstValueIndex(row));
            if (count < 0) {
                throw new IllegalStateException("row [" + row + "] has a negative element count [" + count + "]");
            }
            return count;
        }

        private IllegalStateException inconsistent(int leaf, String detail) {
            return new IllegalStateException("leaf [" + leaf + "] of row [" + row + "] is inconsistent: " + detail);
        }

        /** The number of values leaf {@code leaf} has on the current element. */
        public int valueCount(int leaf) {
            checkOnElement();
            if (counts[leaf].isNull(row)) {
                return 1;
            }
            IntBlock leafCounts = (IntBlock) counts[leaf];
            return leafCounts.getInt(leafCounts.getFirstValueIndex(row) + element);
        }

        /**
         * Appends the current element's values of leaf {@code leaf} to {@code builder} as one position: a null for none, a
         * value, or a multivalue. The builder must be of the leaf's element type.
         */
        public void appendElement(int leaf, Block.Builder builder) {
            int count = valueCount(leaf);
            if (count == 0) {
                builder.appendNull();
                return;
            }
            if (count > 1) {
                builder.beginPositionEntry();
            }
            copyValues(values[leaf], nextValue[leaf], count, builder);
            if (count > 1) {
                builder.endPositionEntry();
            }
        }

        /** Moves to the next element of the row. */
        public void nextElement() {
            checkOnElement();
            for (int l = 0; l < values.length; l++) {
                nextValue[l] += valueCount(l);
            }
            element++;
        }

        private void checkOnElement() {
            if (row < 0 || element >= rowElements) {
                throw new IllegalStateException("the cursor is not on an element");
            }
        }
    }

    /**
     * Element grain again: what {@link #unfold} returns, which the caller owns.
     *
     * @param elementParents per element, the row it belongs to
     * @param elementValues  per leaf, one position per element
     */
    public record Unfolded(IntVector elementParents, Block[] elementValues) implements Releasable {
        @Override
        public void close() {
            Releasables.closeExpectNoException(elementParents);
            Releasables.closeExpectNoException(elementValues);
        }
    }

    /**
     * Reads the layout at {@code offset} of {@code blocks}, over {@code rows} rows, back to element grain; each leaf's
     * block is of the element type of its values block.
     */
    public static Unfolded unfold(Block[] blocks, int offset, int leaves, int rows, BlockFactory blockFactory) {
        Cursor cursor = new Cursor(blocks, offset, leaves);
        IntVector.Builder parents = null;
        Block.Builder[] builders = new Block.Builder[leaves];
        Block[] built = new Block[leaves];
        try {
            parents = blockFactory.newIntVectorBuilder(rows);
            for (int l = 0; l < leaves; l++) {
                builders[l] = blocks[offset + 1 + 2 * l].elementType().newBlockBuilder(rows, blockFactory);
            }
            for (int r = 0; r < rows; r++) {
                int elements = cursor.row(r);
                for (int e = 0; e < elements; e++) {
                    parents.appendInt(r);
                    for (int l = 0; l < leaves; l++) {
                        cursor.appendElement(l, builders[l]);
                    }
                    cursor.nextElement();
                }
            }
            for (int l = 0; l < leaves; l++) {
                built[l] = builders[l].build();
            }
            IntVector elementParents = parents.build();
            return new Unfolded(elementParents, built);
        } catch (RuntimeException e) {
            Releasables.closeExpectNoException(built);
            throw e;
        } finally {
            Releasables.closeExpectNoException(parents);
            Releasables.closeExpectNoException(builders);
        }
    }
}
