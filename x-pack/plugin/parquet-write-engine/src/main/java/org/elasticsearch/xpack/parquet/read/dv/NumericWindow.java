/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.parquet.read.dv;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BlockDocValuesReader;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetPositionalReader;

import java.util.List;

/**
 * A {@link ColumnWindow} of a column that Lucene serves as {@code long}: 32 and 64 bit integers, floating point numbers (as the sortable
 * long of their field) and booleans (as 0 and 1).
 */
final class NumericWindow extends ColumnWindow {

    /** The values of a page, after the conversion of the field. */
    static final class NumericPage extends DecodedPageCache.ColumnPage {
        private final long[] values;

        NumericPage(int start, int count, @Nullable boolean[] present, long[] values) {
            super(start, count, present);
            this.values = values;
        }

        long value(int doc) {
            return values[doc - start()];
        }

        @Override
        long valuesWeight() {
            return 8L * values.length;
        }
    }

    private final Conversion conversion;

    NumericWindow(
        ParquetPositionalReader reader,
        ColumnWindow.FileLayout layout,
        String field,
        String column,
        long firstRow,
        int maxDoc,
        int windowSize,
        ParquetDocValuesProducer owner,
        DecodedPageCache cache,
        BlockFactory blockFactory,
        Conversion conversion
    ) {
        super(reader, layout, field, column, firstRow, maxDoc, windowSize, owner, cache, blockFactory);
        this.conversion = conversion;
    }

    @Override
    protected DecodedPageCache.ColumnPage decode(Block block, int count, int startDoc, @Nullable boolean[] present) {
        long[] values = new long[count];
        // a block without multivalued positions needs no check of each position
        boolean single = block.mayHaveMultivaluedFields() == false;
        if (block instanceof LongBlock longs) {
            for (int i = 0; i < count; i++) {
                if (present == null || present[i]) {
                    int index = single ? longs.getFirstValueIndex(i) : singleValueIndex(longs, i);
                    values[i] = conversion.apply(longs.getLong(index));
                }
            }
        } else if (block instanceof IntBlock ints) {
            for (int i = 0; i < count; i++) {
                if (present == null || present[i]) {
                    int index = single ? ints.getFirstValueIndex(i) : singleValueIndex(ints, i);
                    values[i] = conversion.apply(ints.getInt(index));
                }
            }
        } else if (block instanceof DoubleBlock doubles) {
            // a FLOAT or DOUBLE column, which the conversion encodes as the sortable long of the field
            for (int i = 0; i < count; i++) {
                if (present == null || present[i]) {
                    int index = single ? doubles.getFirstValueIndex(i) : singleValueIndex(doubles, i);
                    values[i] = conversion.applyDouble(doubles.getDouble(index));
                }
            }
        } else if (block instanceof BooleanBlock booleans) {
            // a boolean field keeps 0 and 1 in its doc values
            for (int i = 0; i < count; i++) {
                if (present == null || present[i]) {
                    int index = single ? booleans.getFirstValueIndex(i) : singleValueIndex(booleans, i);
                    values[i] = booleans.getBoolean(index) ? 1L : 0L;
                }
            }
        } else if (block.areAllValuesNull() == false) {
            throw new IllegalStateException("cannot serve numeric doc values from a [" + block.getClass().getSimpleName() + "]");
        }
        return new NumericPage(startDoc, count, present, values);
    }

    Conversion conversion() {
        return conversion;
    }

    /**
     * Writes the values of the blocks of a batch read, in order, into one block of the factory: as doubles through {@code toDouble},
     * as ints, or as longs. The value of a position is the one that {@link #decode} would give it, so the batch and the per-document
     * paths agree. The caller keeps the blocks.
     */
    BlockLoader.Block copy(
        List<Block> runs,
        int count,
        BlockLoader.BlockFactory factory,
        @Nullable BlockDocValuesReader.ToDouble toDouble,
        boolean toInt
    ) {
        if (toDouble != null) {
            try (BlockLoader.DoubleBuilder builder = factory.doubles(count)) {
                for (Block run : runs) {
                    for (int i = 0; i < run.getPositionCount(); i++) {
                        if (run.isNull(i)) {
                            builder.appendNull();
                        } else {
                            builder.appendDouble(toDouble.convert(valueAt(run, i)));
                        }
                    }
                }
                return builder.build();
            }
        }
        if (toInt) {
            try (BlockLoader.IntBuilder builder = factory.ints(count)) {
                for (Block run : runs) {
                    for (int i = 0; i < run.getPositionCount(); i++) {
                        if (run.isNull(i)) {
                            builder.appendNull();
                        } else {
                            builder.appendInt(Math.toIntExact(valueAt(run, i)));
                        }
                    }
                }
                return builder.build();
            }
        }
        try (BlockLoader.LongBuilder builder = factory.longs(count)) {
            for (Block run : runs) {
                for (int i = 0; i < run.getPositionCount(); i++) {
                    if (run.isNull(i)) {
                        builder.appendNull();
                    } else {
                        builder.appendLong(valueAt(run, i));
                    }
                }
            }
            return builder.build();
        }
    }

    /** The doc value of a position of a block of the reader, which has a value. */
    private long valueAt(Block block, int position) {
        boolean single = block.mayHaveMultivaluedFields() == false;
        int index = single ? block.getFirstValueIndex(position) : singleValueIndex(block, position);
        return switch (block) {
            case LongBlock longs -> conversion.apply(longs.getLong(index));
            case IntBlock ints -> conversion.apply(ints.getInt(index));
            case DoubleBlock doubles -> conversion.applyDouble(doubles.getDouble(index));
            case BooleanBlock booleans -> booleans.getBoolean(index) ? 1L : 0L;
            default -> throw new IllegalStateException("cannot serve numeric doc values from a [" + block.getClass().getSimpleName() + "]");
        };
    }

    /** The value of a document in the loaded page. */
    long value(int doc) {
        return ((NumericPage) page()).value(doc);
    }

    static int singleValueIndex(Block block, int position) {
        if (block.getValueCount(position) != 1) {
            throw new IllegalStateException("multi-valued Parquet columns are not supported yet");
        }
        return block.getFirstValueIndex(position);
    }
}
