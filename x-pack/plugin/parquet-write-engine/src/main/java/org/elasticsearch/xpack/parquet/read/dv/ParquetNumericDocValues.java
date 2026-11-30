/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.parquet.read.dv;

import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BlockDocValuesReader;

import java.io.IOException;
import java.util.List;

/**
 * Numeric doc values over a {@link NumericWindow}. ES|QL reads a batch of documents in one call ({@link #tryRead}); the Lucene
 * iterator, which moves one document at a time, is the fallback.
 */
final class ParquetNumericDocValues extends NumericDocValues implements BlockLoader.OptionalColumnAtATimeReader {

    private final NumericWindow window;
    private int doc = -1;

    ParquetNumericDocValues(NumericWindow window) {
        this.window = window;
    }

    @Override
    public int docID() {
        return doc;
    }

    @Override
    public int nextDoc() throws IOException {
        return advance(doc + 1);
    }

    @Override
    public int advance(int target) throws IOException {
        if (target >= window.maxDoc()) {
            return doc = DocIdSetIterator.NO_MORE_DOCS;
        }
        return doc = window.nextPresent(target);
    }

    @Override
    public boolean advanceExact(int target) throws IOException {
        window.ensure(target);
        doc = target;
        return window.has(target);
    }

    @Override
    public long cost() {
        return window.maxDoc();
    }

    @Override
    public long longValue() {
        return window.value(doc);
    }

    /**
     * The values of the documents {@code docs[offset..]} as a block. The documents are in order, and the window reads them in one call
     * for each row group they touch, each page decoded once. When they lie in one row group, the field needs no conversion and the
     * reader's block already has the type that the caller asks for, that block is returned as it is. Otherwise the values go straight
     * from the reader's blocks into the caller's builder.
     */
    @Override
    public BlockLoader.Block tryRead(
        BlockLoader.BlockFactory factory,
        BlockLoader.Docs docs,
        int offset,
        boolean nullsFiltered,
        BlockDocValuesReader.ToDouble toDouble,
        boolean toInt,
        boolean binaryMultiValuedFormat
    ) throws IOException {
        int count = docs.count() - offset;
        if (count <= 0 || binaryMultiValuedFormat) {
            return null;
        }
        BlockFactory compute = ParquetBlocks.computeFactory(factory);
        List<Block> runs = window.readRuns(docs, offset, count, compute != null ? compute : window.blockFactory());
        try {
            if (compute != null && runs.size() == 1 && toDouble == null && window.conversion() == Conversion.NONE) {
                Block run = runs.get(0);
                if (toInt ? run instanceof IntBlock : run instanceof LongBlock) {
                    // the caller owns it now
                    runs.clear();
                    return run;
                }
            }
            return window.copy(runs, count, factory, toDouble, toInt);
        } finally {
            Releasables.close(runs);
        }
    }
}
