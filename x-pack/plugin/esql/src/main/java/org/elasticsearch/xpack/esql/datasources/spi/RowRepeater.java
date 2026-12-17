/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.arrow.BytesRefArrowBufBlock;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * Repeats the rows of a batch once per element of an expanded list, for the columns outside the list. The result equals
 * {@link Block#filter}, without copying strings where the output uses them densely enough for a dictionary to pay off. A
 * dictionary made here can hold equal strings twice, and strings that no row has. Grouping handles both, as each row of a
 * block with such a dictionary has one value.
 * <p>
 * Serves one batch, so that its string columns can share their ordinals.
 */
public final class RowRepeater implements Releasable {

    /** Positions counted between density checks in {@link #usesDensely}. */
    private static final int DENSITY_CHUNK = 256;

    private final BlockFactory blockFactory;
    private final int[] rows;
    private final int rowCount;
    private final boolean unchanged;
    private IntVector rowOrdinals;

    /**
     * @param rows for each output row, the batch row to take. Kept by the blocks this returns, so it must not change. It should
     *             name nearly every row of the batch: strings keep the whole batch's values alive.
     * @param rowCount how many rows the batch has
     */
    public RowRepeater(BlockFactory blockFactory, int[] rows, int rowCount) {
        this.blockFactory = blockFactory;
        this.rows = rows;
        this.rowCount = rowCount;
        this.unchanged = rows.length == rowCount && isIdentity(rows);
    }

    private static boolean isIdentity(int[] rows) {
        for (int i = 0; i < rows.length; i++) {
            if (rows[i] != i) {
                return false;
            }
        }
        return true;
    }

    /** The repeated block. The caller closes both it and {@code block}. */
    public Block repeat(Block block) {
        assert block.getPositionCount() == rowCount : block.getPositionCount() + " positions, expected " + rowCount;
        if (unchanged) {
            block.incRef();
            return block;
        }
        // An Arrow block's vector is a view that does not keep the block's buffers, so its strings are copied.
        if (block instanceof BytesRefBlock strings && block instanceof BytesRefArrowBufBlock == false) {
            OrdinalBytesRefBlock encoded = strings.asOrdinals();
            if (encoded != null) {
                if (usesDensely(encoded.getOrdinalsBlock(), rows, encoded.getDictionaryVector().getPositionCount())) {
                    return withDictionary(repeat(encoded.getOrdinalsBlock()), encoded.getDictionaryVector());
                }
            } else {
                BytesRefVector vector = strings.asVector();
                if (vector != null
                    && vector.isConstant() == false
                    && OrdinalBytesRefBlock.isDense(rows.length, vector.getPositionCount())) {
                    return withDictionary(rowOrdinals(), vector);
                }
            }
        }
        return block.filter(true, rows);
    }

    /**
     * Whether the values at {@code positions} are enough for a dictionary of {@code dictionarySize} entries, as
     * {@link OrdinalBytesRefBlock#isDense} counts a whole block's: a null gives a dictionary nothing to work on, and a
     * position can hold several values. What groups by dictionary entry does work for every entry, so a dictionary that the
     * selection barely uses costs more than copying the few strings. Counted in chunks, so that the loop has no exit branch
     * and still stops once the selection is dense.
     */
    public static boolean usesDensely(IntBlock ordinals, int[] positions, int dictionarySize) {
        if (ordinals.asVector() != null) {
            return OrdinalBytesRefBlock.isDense(positions.length, dictionarySize);
        }
        long values = 0;
        for (int start = 0; start < positions.length; start += DENSITY_CHUNK) {
            int end = Math.min(start + DENSITY_CHUNK, positions.length);
            for (int i = start; i < end; i++) {
                values += ordinals.getValueCount(positions[i]);
            }
            if (OrdinalBytesRefBlock.isDense(values, dictionarySize)) {
                return true;
            }
        }
        return false;
    }

    private static Block withDictionary(Block ordinals, BytesRefVector dictionary) {
        dictionary.incRef();
        return new OrdinalBytesRefBlock((IntBlock) ordinals, dictionary);
    }

    private Block rowOrdinals() {
        if (rowOrdinals == null) {
            rowOrdinals = blockFactory.newIntArrayVector(rows, rows.length);
        }
        rowOrdinals.incRef();
        return rowOrdinals.asBlock();
    }

    @Override
    public void close() {
        Releasables.close(rowOrdinals);
    }
}
