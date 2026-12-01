/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.List;

/**
 * Builds the columns of a filled late-materialization page from the decode windows it is made of,
 * copying each surviving row at most once.
 *
 * <p>A selective filter leaves only a few survivors per {@code batchSize} decode window, so the
 * iterator joins several windows into one output page. Compacting every window and then
 * concatenating the compacted blocks would copy each survivor twice. Instead a window may keep a
 * column at full source width together with the survivor positions ({@link Window#positionsFor}),
 * or as the separate runs a sparse decode produced ({@link PageColumnReader#readSparseRuns}), and
 * {@link #gatherColumn} takes the survivors of every window in one pass.
 *
 * <p>Keyword columns whose pieces are all {@link OrdinalBytesRefBlock}s over one dictionary
 * instance (each column chunk shares one, see {@code PageColumnReader}) stay ordinal, so only
 * ordinals are copied; if every gathered ordinal is the same the page becomes a constant block.
 * The page stays ordinal only when it is dense over the dictionary
 * ({@link OrdinalBytesRefBlock#isDense}), the same gate {@code PageColumnReader.filterBlock}
 * applies to a single window, so a sparse page does not keep a large dictionary alive. Pieces that
 * are constant {@code BytesRef} blocks of one value stay constant. Dictionaries are compared by
 * identity only: comparing their contents costs as much as the copy it would avoid. Anything else
 * is copied value by value.
 */
final class FilledPageGather {

    private FilledPageGather() {}

    /**
     * One decoded window of a filled page. Each column is held in one of three ways: a block of
     * exactly {@link #rows()} survivors; a block that still holds every decoded source row, whose
     * survivors are the first {@code rows} entries of {@link #positionsFor}; or the runs of a sparse
     * decode, whose positions sum to {@code rows}.
     *
     * <p>Owns its blocks until {@link #gatherColumn} takes them; {@link #close()} releases whatever
     * it still holds, so a window can be closed at any point exactly once.
     */
    static final class Window implements Releasable {
        private final Block[] blocks;
        @Nullable
        private final Block[][] runs;
        private final int rows;
        @Nullable
        private final int[] positions;
        @Nullable
        private final boolean[] uncompacted;

        private Window(Block[] blocks, @Nullable Block[][] runs, int rows, @Nullable int[] positions, @Nullable boolean[] uncompacted) {
            this.blocks = blocks;
            this.runs = runs;
            this.rows = rows;
            this.positions = positions;
            this.uncompacted = uncompacted;
        }

        /** A window whose blocks all hold exactly {@code rows} survivors. */
        static Window compacted(Block[] blocks, int rows) {
            return new Window(blocks, null, rows, null, null);
        }

        /**
         * A window where the columns flagged in {@code uncompacted} still hold every decoded source
         * row and {@code positions[0, rows)} selects the survivors; the other columns hold exactly
         * {@code rows} survivors.
         */
        static Window withUncompacted(Block[] blocks, int rows, int[] positions, boolean[] uncompacted) {
            assert positions.length >= rows : "positions [" + positions.length + "] < rows [" + rows + "]";
            return new Window(blocks, null, rows, positions, uncompacted);
        }

        /**
         * The general form: a column with non-null {@code runs[col]} is held as those runs (and
         * {@code blocks[col]} must be {@code null}), a column flagged in {@code uncompacted} at full
         * source width with {@code positions}, any other column as {@code rows} survivors.
         */
        static Window of(Block[] blocks, @Nullable Block[][] runs, int rows, @Nullable int[] positions, @Nullable boolean[] uncompacted) {
            assert (positions == null) == (uncompacted == null) : "positions and uncompacted come together";
            assert positions == null || positions.length >= rows : "positions [" + positions.length + "] < rows [" + rows + "]";
            assert runsAreExclusive(blocks, runs, uncompacted);
            return new Window(blocks, runs, rows, positions, uncompacted);
        }

        private static boolean runsAreExclusive(Block[] blocks, @Nullable Block[][] runs, @Nullable boolean[] uncompacted) {
            if (runs != null) {
                for (int col = 0; col < runs.length; col++) {
                    if (runs[col] != null && (blocks[col] != null || (uncompacted != null && uncompacted[col]))) {
                        return false;
                    }
                }
            }
            return true;
        }

        int rows() {
            return rows;
        }

        /** True when at least one column still holds full source width. */
        boolean holdsUncompacted() {
            return positions != null;
        }

        /** Survivor positions to take from column {@code col}, or {@code null} if it is already compacted. */
        @Nullable
        int[] positionsFor(int col) {
            return uncompacted != null && uncompacted[col] ? positions : null;
        }

        /** The block still held for {@code col}, or {@code null} once taken or when held as runs; for tests. */
        Block block(int col) {
            return blocks[col];
        }

        @Nullable
        private Block[] runs(int col) {
            return runs == null ? null : runs[col];
        }

        /** Releases column {@code col} and clears its slots. */
        private void releaseColumn(int col) {
            Releasables.closeExpectNoException(blocks[col]);
            blocks[col] = null;
            if (runs != null && runs[col] != null) {
                Releasables.closeExpectNoException(runs[col]);
                runs[col] = null;
            }
        }

        /** Releases the blocks still held. Clears each slot, so closing twice releases nothing twice. */
        @Override
        public void close() {
            for (int col = 0; col < blocks.length; col++) {
                releaseColumn(col);
            }
        }
    }

    /**
     * One block of a column to take survivors from: its first {@code count} positions, or
     * {@code block[positions[0, count)]} when {@code positions} is non-null.
     */
    private record Piece(Block block, @Nullable int[] positions, int count, boolean fromRuns) {}

    /** The pieces of column {@code col} in page order. */
    private static List<Piece> pieces(List<Window> windows, int col) {
        List<Piece> pieces = new ArrayList<>(windows.size());
        for (Window window : windows) {
            Block[] runs = window.runs(col);
            if (runs != null) {
                for (Block run : runs) {
                    pieces.add(new Piece(run, null, run.getPositionCount(), true));
                }
            } else {
                pieces.add(new Piece(window.blocks[col], window.positionsFor(col), window.rows, false));
            }
        }
        return pieces;
    }

    /**
     * Builds column {@code col} of a page of {@code totalRows} rows from {@code windows}, whose row
     * counts sum to {@code totalRows}. On success every window's block(s) for {@code col} have been
     * released or handed to the result and the slots cleared. On a throw nothing is released and
     * the windows still own their blocks.
     */
    static Block gatherColumn(List<Window> windows, int col, int totalRows, BlockFactory blockFactory) {
        assert windows.isEmpty() == false : "gather requires at least one window";
        List<Piece> pieces = pieces(windows, col);
        assert sumCounts(pieces) == totalRows : "pieces hold " + sumCounts(pieces) + " rows, page " + totalRows;
        if (pieces.size() == 1 && sparseOrdinalRun(pieces.get(0)) == false) {
            // One piece: hand the block over, or compact it once. filterBlock closes the source on
            // success only, matching this method's contract.
            Piece piece = pieces.get(0);
            Block result = piece.positions == null
                ? piece.block
                : PageColumnReader.filterBlock(piece.block, piece.positions, piece.count, blockFactory);
            clearWithoutRelease(windows.get(0), col);
            return result;
        }
        ElementType type = ElementType.NULL;
        for (Piece piece : pieces) {
            ElementType et = piece.block.elementType();
            if (et != ElementType.NULL) {
                assert type == ElementType.NULL || type == et : "mixed element types " + type + " vs " + et;
                type = et;
            }
        }
        Block result;
        if (type == ElementType.NULL) {
            result = blockFactory.newConstantNullBlock(totalRows);
        } else {
            result = type == ElementType.BYTES_REF ? gatherKeepingBytesRefShape(pieces, totalRows, blockFactory) : null;
            if (result == null) {
                result = gatherValues(pieces, type, totalRows, blockFactory);
            }
        }
        // Release only after the result exists, so a throw above leaves every input with its window.
        for (Window window : windows) {
            window.releaseColumn(col);
        }
        return result;
    }

    /**
     * True for a sparse-decode run that is ordinal but sparse over its dictionary. Such a run (a
     * contiguous survivor range read with {@code readBatch}) never went through a density gate, so
     * it is copied rather than handed over and does not keep a large dictionary alive.
     */
    private static boolean sparseOrdinalRun(Piece piece) {
        return piece.fromRuns && piece.block instanceof OrdinalBytesRefBlock ordinal && ordinal.isDense() == false;
    }

    /** Clears column {@code col} of a window whose only block was handed to the result. */
    private static void clearWithoutRelease(Window window, int col) {
        window.blocks[col] = null;
        if (window.runs != null) {
            window.runs[col] = null;
        }
    }

    private static int sumCounts(List<Piece> pieces) {
        int total = 0;
        for (Piece piece : pieces) {
            total += piece.count;
        }
        return total;
    }

    /**
     * Keeps a constant or ordinal shape when every piece allows it, or returns {@code null},
     * having allocated nothing, so the caller copies values.
     */
    @Nullable
    private static Block gatherKeepingBytesRefShape(List<Piece> pieces, int totalRows, BlockFactory blockFactory) {
        BytesRef constant = sameConstantValue(pieces);
        if (constant != null) {
            return blockFactory.newConstantBytesRefBlockWith(constant, totalRows);
        }
        return gatherOrdinals(pieces, totalRows, blockFactory);
    }

    /**
     * The value shared by every piece when each is a constant {@code BytesRef} vector of one
     * value, else {@code null}. Filtering a constant block keeps it constant, so survivor positions
     * do not matter here.
     */
    @Nullable
    private static BytesRef sameConstantValue(List<Piece> pieces) {
        BytesRef first = null;
        BytesRef scratch = new BytesRef();
        for (Piece piece : pieces) {
            BytesRefVector vector = ((BytesRefBlock) piece.block).asVector();
            if (vector == null || vector.isConstant() == false) {
                return null;
            }
            BytesRef value = vector.getBytesRef(0, scratch);
            if (first == null) {
                first = BytesRef.deepCopyOf(value);
            } else if (first.bytesEquals(value) == false) {
                return null;
            }
        }
        return first;
    }

    /**
     * Gathers only the ordinals when every piece is an {@link OrdinalBytesRefBlock} over the same
     * dictionary instance (or all null) and the page is dense over that dictionary. Returns a constant block
     * when every gathered ordinal is the same, otherwise an ordinal block holding its own
     * dictionary reference. Returns {@code null}, having allocated nothing, when the pieces do not
     * qualify.
     */
    @Nullable
    private static Block gatherOrdinals(List<Piece> pieces, int totalRows, BlockFactory blockFactory) {
        BytesRefVector dictionary = null;
        Block.MvOrdering mvOrdering = null;
        for (Piece piece : pieces) {
            Block block = piece.block;
            if (block instanceof OrdinalBytesRefBlock ordinal) {
                BytesRefVector pieceDictionary = ordinal.getDictionaryVector();
                if (dictionary == null) {
                    dictionary = pieceDictionary;
                    mvOrdering = ordinal.mvOrdering();
                } else if (dictionary != pieceDictionary) {
                    return null;
                } else if (mvOrdering != ordinal.mvOrdering()) {
                    mvOrdering = Block.MvOrdering.UNORDERED;
                }
            } else if (block.elementType() != ElementType.NULL) {
                return null;
            }
        }
        if (dictionary == null || OrdinalBytesRefBlock.isDense(nonNullValues(pieces), dictionary.getPositionCount()) == false) {
            return null;
        }
        IntBlock ordinals;
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(totalRows)) {
            for (Piece piece : pieces) {
                Block source = piece.block instanceof OrdinalBytesRefBlock ordinal ? ordinal.getOrdinalsBlock() : piece.block;
                appendRows(builder, source, piece.positions, piece.count);
            }
            ordinals = builder.mvOrdering(mvOrdering).build();
        }
        IntVector ordinalsVector = ordinals.asVector();
        if (ordinalsVector != null && allSame(ordinalsVector)) {
            try {
                // newConstantBytesRefBlockWith deep-copies the value, so the block holds no dictionary ref.
                return blockFactory.newConstantBytesRefBlockWith(
                    dictionary.getBytesRef(ordinalsVector.getInt(0), new BytesRef()),
                    totalRows
                );
            } finally {
                ordinals.close();
            }
        }
        // Nothing below can throw, so the dictionary ref is handed to the result as soon as it is taken.
        dictionary.incRef();
        return new OrdinalBytesRefBlock(ordinals, dictionary);
    }

    /**
     * The values (not positions) the pieces contribute: the density gate counts what a consumer's
     * dictionary fast path would visit, so null positions do not count, matching
     * {@link OrdinalBytesRefBlock#isDense()}.
     */
    private static long nonNullValues(List<Piece> pieces) {
        long values = 0;
        for (Piece piece : pieces) {
            Block block = piece.block;
            if (piece.positions == null && piece.count == block.getPositionCount()) {
                values += block.getTotalValueCount();
            } else {
                for (int i = 0; i < piece.count; i++) {
                    values += block.getValueCount(piece.positions == null ? i : piece.positions[i]);
                }
            }
        }
        return values;
    }

    /** True when every ordinal is the same; built vectors never report {@code isConstant()} themselves. */
    private static boolean allSame(IntVector ordinals) {
        int first = ordinals.getInt(0);
        for (int i = 1; i < ordinals.getPositionCount(); i++) {
            if (ordinals.getInt(i) != first) {
                return false;
            }
        }
        return true;
    }

    private static Block gatherValues(List<Piece> pieces, ElementType type, int totalRows, BlockFactory blockFactory) {
        try (Block.Builder builder = type.newBlockBuilder(totalRows, blockFactory)) {
            for (Piece piece : pieces) {
                appendRows(builder, piece.block, piece.positions, piece.count);
            }
            return builder.mvOrdering(commonMvOrdering(pieces)).build();
        }
    }

    /**
     * The ordering every non-null piece declares, else {@code UNORDERED}, so a gathered page keeps
     * the same flag a single-window page (filtered, not copied) would carry.
     */
    private static Block.MvOrdering commonMvOrdering(List<Piece> pieces) {
        Block.MvOrdering common = null;
        for (Piece piece : pieces) {
            Block block = piece.block;
            if (block.elementType() == ElementType.NULL) {
                continue;
            }
            if (common == null) {
                common = block.mvOrdering();
            } else if (common != block.mvOrdering()) {
                return Block.MvOrdering.UNORDERED;
            }
        }
        return common == null ? Block.MvOrdering.UNORDERED : common;
    }

    /**
     * Appends {@code source[positions[0, count)]} to {@code builder}, or its first {@code count}
     * positions when {@code positions} is {@code null}. Runs of consecutive positions are copied as
     * one range.
     */
    private static void appendRows(Block.Builder builder, Block source, @Nullable int[] positions, int count) {
        if (builder instanceof BytesRefBlock.Builder bytesBuilder && source instanceof BytesRefBlock bytes) {
            // Position by position with one scratch: the range copy allocates a scratch per call,
            // which adds up over the many one-row runs of a sparse decode.
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < count; i++) {
                bytesBuilder.copyFrom(bytes, positions == null ? i : positions[i], scratch);
            }
            return;
        }
        if (positions == null) {
            builder.copyFrom(source, 0, count);
            return;
        }
        int i = 0;
        while (i < count) {
            int start = positions[i++];
            int end = start + 1;
            while (i < count && positions[i] == end) {
                end++;
                i++;
            }
            builder.copyFrom(source, start, end);
        }
    }
}
