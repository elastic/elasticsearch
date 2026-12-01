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

import java.util.Arrays;
import java.util.List;

/**
 * Builds the columns of a filled late-materialization page from the decode windows it is made of,
 * copying each surviving row at most once.
 *
 * <p>A selective filter leaves only a few survivors per {@code batchSize} decode window, so the
 * iterator joins several windows into one output page. Compacting every window and then
 * concatenating the compacted blocks would copy each survivor twice. Instead a window may keep a
 * column at full source width together with the survivor positions ({@link Window#positionsFor}),
 * and {@link #gatherColumn} takes the survivors of every window in one pass.
 *
 * <p>Keyword columns whose windows are all {@link OrdinalBytesRefBlock}s over one dictionary
 * instance (each column chunk shares one, see {@code PageColumnReader}) stay ordinal, so only
 * ordinals are copied; if every gathered ordinal is the same the page becomes a constant block.
 * The page stays ordinal only when it is dense over the dictionary
 * ({@link OrdinalBytesRefBlock#isDense}), the same gate {@code PageColumnReader.filterBlock} applies to a
 * single window, so a sparse page does not keep a large dictionary alive. Windows that are constant {@code BytesRef} blocks of
 * one value stay constant. Dictionaries are compared by identity only: comparing their contents
 * costs as much as the copy it would avoid. Anything else is copied value by value.
 */
final class FilledPageGather {

    private FilledPageGather() {}

    /**
     * One decoded window of a filled page. Each column's block either holds exactly {@link #rows()}
     * survivors, or (when {@link #positionsFor} is non-null) still holds every decoded source row
     * and the survivors are the first {@code rows} entries of the positions.
     *
     * <p>Owns its blocks until {@link #gatherColumn} takes them; {@link #close()} releases whatever
     * it still holds, so a window can be closed at any point exactly once.
     */
    static final class Window implements Releasable {
        private final Block[] blocks;
        private final int rows;
        @Nullable
        private final int[] positions;
        @Nullable
        private final boolean[] uncompacted;

        private Window(Block[] blocks, int rows, @Nullable int[] positions, @Nullable boolean[] uncompacted) {
            this.blocks = blocks;
            this.rows = rows;
            this.positions = positions;
            this.uncompacted = uncompacted;
        }

        /** A window whose blocks all hold exactly {@code rows} survivors. */
        static Window compacted(Block[] blocks, int rows) {
            return new Window(blocks, rows, null, null);
        }

        /**
         * A window where the columns flagged in {@code uncompacted} still hold every decoded source
         * row and {@code positions[0, rows)} selects the survivors; the other columns hold exactly
         * {@code rows} survivors.
         */
        static Window withUncompacted(Block[] blocks, int rows, int[] positions, boolean[] uncompacted) {
            assert positions.length >= rows : "positions [" + positions.length + "] < rows [" + rows + "]";
            return new Window(blocks, rows, positions, uncompacted);
        }

        int rows() {
            return rows;
        }

        /** True when at least one column still holds full source width. */
        boolean holdsUncompacted() {
            if (uncompacted != null) {
                for (boolean held : uncompacted) {
                    if (held) {
                        return true;
                    }
                }
            }
            return false;
        }

        /**
         * Bytes the columns still at full source width hold. An ordinal block counts only its
         * ordinals: its dictionary is the column chunk's, shared by every window and kept alive by
         * the reader anyway.
         */
        long uncompactedBytes() {
            long bytes = 0;
            for (int col = 0; col < blocks.length; col++) {
                if (positionsFor(col) != null) {
                    Block block = blocks[col];
                    bytes += block instanceof OrdinalBytesRefBlock ordinal
                        ? ordinal.getOrdinalsBlock().ramBytesUsed()
                        : block.ramBytesUsed();
                }
            }
            return bytes;
        }

        /**
         * Compacts every column still at full source width to the survivors now. On a throw the
         * columns not yet compacted keep their full-width blocks and {@link #close()} still releases
         * every block exactly once.
         */
        void compactUncompacted(BlockFactory blockFactory) {
            for (int col = 0; col < blocks.length; col++) {
                if (positionsFor(col) != null) {
                    // filterBlock closes the source only on success, so the slot owns it until then.
                    blocks[col] = PageColumnReader.filterBlock(blocks[col], positions, rows, blockFactory);
                    uncompacted[col] = false;
                }
            }
        }

        /** Survivor positions to take from column {@code col}, or {@code null} if it is already compacted. */
        @Nullable
        int[] positionsFor(int col) {
            return uncompacted != null && uncompacted[col] ? positions : null;
        }

        /** The block still held for {@code col}, or {@code null} once taken; for tests. */
        Block block(int col) {
            return blocks[col];
        }

        /** Releases the blocks still held. Clears each slot, so closing twice releases nothing twice. */
        @Override
        public void close() {
            Releasables.closeExpectNoException(blocks);
            Arrays.fill(blocks, null);
        }
    }

    /**
     * Builds column {@code col} of a page of {@code totalRows} rows from {@code windows}, whose row
     * counts sum to {@code totalRows}. On success every window's block for {@code col} has been
     * released or handed to the result and its slot cleared. On a throw nothing is released and
     * the windows still own their blocks.
     */
    static Block gatherColumn(List<Window> windows, int col, int totalRows, BlockFactory blockFactory) {
        assert windows.isEmpty() == false : "gather requires at least one window";
        if (windows.size() == 1) {
            // One window: hand the block over, or compact it once. filterBlock closes the source on
            // success only, matching this method's contract.
            Window window = windows.get(0);
            int[] positions = window.positionsFor(col);
            Block block = window.blocks[col];
            Block result = positions == null ? block : PageColumnReader.filterBlock(block, positions, window.rows, blockFactory);
            window.blocks[col] = null;
            return result;
        }
        ElementType type = ElementType.NULL;
        for (Window window : windows) {
            ElementType et = window.blocks[col].elementType();
            if (et != ElementType.NULL) {
                assert type == ElementType.NULL || type == et : "mixed element types " + type + " vs " + et;
                type = et;
            }
        }
        Block result;
        if (type == ElementType.NULL) {
            result = blockFactory.newConstantNullBlock(totalRows);
        } else {
            result = type == ElementType.BYTES_REF ? gatherKeepingBytesRefShape(windows, col, totalRows, blockFactory) : null;
            if (result == null) {
                result = gatherValues(windows, col, type, totalRows, blockFactory);
            }
        }
        // Release only after the result exists, so a throw above leaves every input with its window.
        for (Window window : windows) {
            Releasables.closeExpectNoException(window.blocks[col]);
            window.blocks[col] = null;
        }
        return result;
    }

    /**
     * Keeps a constant or ordinal shape when every window allows it, or returns {@code null},
     * having allocated nothing, so the caller copies values.
     */
    @Nullable
    private static Block gatherKeepingBytesRefShape(List<Window> windows, int col, int totalRows, BlockFactory blockFactory) {
        BytesRef constant = sameConstantValue(windows, col);
        if (constant != null) {
            return blockFactory.newConstantBytesRefBlockWith(constant, totalRows);
        }
        return gatherOrdinals(windows, col, totalRows, blockFactory);
    }

    /**
     * The value shared by every window when each is a constant {@code BytesRef} vector of one
     * value, else {@code null}. Filtering a constant block keeps it constant, so survivor positions
     * do not matter here.
     */
    @Nullable
    private static BytesRef sameConstantValue(List<Window> windows, int col) {
        // first refers into the first window's block, which stays open until the caller has built
        // the result; newConstantBytesRefBlockWith copies it under the breaker, so no copy here.
        BytesRef first = null;
        BytesRef scratch = new BytesRef();
        for (Window window : windows) {
            BytesRefVector vector = ((BytesRefBlock) window.blocks[col]).asVector();
            if (vector == null || vector.isConstant() == false) {
                return null;
            }
            if (first == null) {
                first = vector.getBytesRef(0, new BytesRef());
            } else if (first.bytesEquals(vector.getBytesRef(0, scratch)) == false) {
                return null;
            }
        }
        return first;
    }

    /**
     * Gathers only the ordinals when every window is an {@link OrdinalBytesRefBlock} over the same
     * dictionary instance (or all null) and the page is dense over that dictionary. Returns a constant block
     * when every gathered ordinal is the same, otherwise an ordinal block holding its own
     * dictionary reference. Returns {@code null}, having allocated nothing, when the windows do not
     * qualify.
     */
    @Nullable
    private static Block gatherOrdinals(List<Window> windows, int col, int totalRows, BlockFactory blockFactory) {
        BytesRefVector dictionary = null;
        Block.MvOrdering mvOrdering = null;
        for (Window window : windows) {
            Block block = window.blocks[col];
            if (block instanceof OrdinalBytesRefBlock ordinal) {
                BytesRefVector windowDictionary = ordinal.getDictionaryVector();
                if (dictionary == null) {
                    dictionary = windowDictionary;
                    mvOrdering = ordinal.mvOrdering();
                } else if (dictionary != windowDictionary) {
                    return null;
                } else if (mvOrdering != ordinal.mvOrdering()) {
                    mvOrdering = Block.MvOrdering.UNORDERED;
                }
            } else if (block.elementType() != ElementType.NULL) {
                return null;
            }
        }
        if (dictionary == null || OrdinalBytesRefBlock.isDense(totalRows, dictionary.getPositionCount()) == false) {
            return null;
        }
        IntBlock ordinals;
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(totalRows)) {
            for (Window window : windows) {
                Block block = window.blocks[col];
                Block source = block instanceof OrdinalBytesRefBlock ordinal ? ordinal.getOrdinalsBlock() : block;
                appendRows(builder, source, window.positionsFor(col), window.rows);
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

    private static Block gatherValues(List<Window> windows, int col, ElementType type, int totalRows, BlockFactory blockFactory) {
        try (Block.Builder builder = type.newBlockBuilder(totalRows, blockFactory)) {
            for (Window window : windows) {
                appendRows(builder, window.blocks[col], window.positionsFor(col), window.rows);
            }
            return builder.mvOrdering(commonMvOrdering(windows, col)).build();
        }
    }

    /**
     * The ordering every non-null window declares, else {@code UNORDERED}, so a gathered page keeps
     * the same flag a single-window page (filtered, not copied) would carry.
     */
    private static Block.MvOrdering commonMvOrdering(List<Window> windows, int col) {
        Block.MvOrdering common = null;
        for (Window window : windows) {
            Block block = window.blocks[col];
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
        if (positions == null) {
            builder.copyFrom(source, 0, count);
            return;
        }
        if (builder instanceof BytesRefBlock.Builder bytesBuilder && source instanceof BytesRefBlock bytes) {
            // Position by position with one scratch: the range copy allocates a scratch per call.
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < count; i++) {
                bytesBuilder.copyFrom(bytes, positions[i], scratch);
            }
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
