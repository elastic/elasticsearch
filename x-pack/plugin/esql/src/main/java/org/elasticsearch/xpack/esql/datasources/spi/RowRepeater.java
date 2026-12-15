/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.Vector;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * Repeats the rows of a batch once per element of an expanded list, for the columns outside the list. The result equals
 * {@link Block#filter}, without copying strings where that can be avoided.
 * <p>
 * Serves one batch, so that its string columns can share their ordinals.
 */
public final class RowRepeater implements Releasable {

    private final BlockFactory blockFactory;
    private final int[] rows;
    private final int length;
    private final boolean unchanged;
    private IntVector rowOrdinals;

    /**
     * @param rows for each output row, the batch row to take. Kept by the blocks this returns, so it must not change. It should
     *             name nearly every row of the batch: strings keep the whole batch's values alive.
     * @param length how many entries of {@code rows} are used
     * @param rowCount how many rows the batch has
     */
    public RowRepeater(BlockFactory blockFactory, int[] rows, int length, int rowCount) {
        this.blockFactory = blockFactory;
        this.rows = rows;
        this.length = length;
        this.unchanged = length == rowCount && isIdentity(rows, length);
    }

    private static boolean isIdentity(int[] rows, int length) {
        for (int i = 0; i < length; i++) {
            if (rows[i] != i) {
                return false;
            }
        }
        return true;
    }

    /** The repeated block. The caller closes both it and {@code block}. */
    public Block repeat(Block block) {
        if (unchanged) {
            block.incRef();
            return block;
        }
        if (block instanceof BytesRefBlock strings) {
            OrdinalBytesRefBlock encoded = strings.asOrdinals();
            if (encoded != null) {
                return withDictionary(repeat(encoded.getOrdinalsBlock()), encoded.getDictionaryVector());
            }
        }
        Vector vector = block.asVector();
        if (vector != null && vector.isConstant() == false) {
            if (vector instanceof BytesRefVector strings) {
                return withDictionary(rowOrdinals(), strings);
            }
            if (vector instanceof LongVector longs) {
                return repeatLongs(longs);
            }
            if (vector instanceof IntVector ints) {
                return repeatInts(ints);
            }
            if (vector instanceof DoubleVector doubles) {
                return repeatDoubles(doubles);
            }
            if (vector instanceof BooleanVector booleans) {
                return repeatBooleans(booleans);
            }
        }
        return block.filter(true, rows, 0, length);
    }

    private static Block withDictionary(Block ordinals, BytesRefVector dictionary) {
        dictionary.incRef();
        return new OrdinalBytesRefBlock((IntBlock) ordinals, dictionary);
    }

    private Block rowOrdinals() {
        if (rowOrdinals == null) {
            rowOrdinals = blockFactory.newIntArrayVector(rows, length);
        }
        rowOrdinals.incRef();
        return rowOrdinals.asBlock();
    }

    private Block repeatLongs(LongVector vector) {
        try (LongVector.FixedBuilder builder = blockFactory.newLongVectorFixedBuilder(length)) {
            for (int i = 0; i < length; i++) {
                builder.appendLong(i, vector.getLong(rows[i]));
            }
            return builder.build().asBlock();
        }
    }

    private Block repeatInts(IntVector vector) {
        try (IntVector.FixedBuilder builder = blockFactory.newIntVectorFixedBuilder(length)) {
            for (int i = 0; i < length; i++) {
                builder.appendInt(i, vector.getInt(rows[i]));
            }
            return builder.build().asBlock();
        }
    }

    private Block repeatDoubles(DoubleVector vector) {
        try (DoubleVector.FixedBuilder builder = blockFactory.newDoubleVectorFixedBuilder(length)) {
            for (int i = 0; i < length; i++) {
                builder.appendDouble(i, vector.getDouble(rows[i]));
            }
            return builder.build().asBlock();
        }
    }

    private Block repeatBooleans(BooleanVector vector) {
        try (BooleanVector.FixedBuilder builder = blockFactory.newBooleanVectorFixedBuilder(length)) {
            for (int i = 0; i < length; i++) {
                builder.appendBoolean(i, vector.getBoolean(rows[i]));
            }
            return builder.build().asBlock();
        }
    }

    @Override
    public void close() {
        Releasables.close(rowOrdinals);
    }
}
