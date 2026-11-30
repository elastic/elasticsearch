/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.parquet.read.dv;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefHash;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BlockDocValuesReader;
import org.elasticsearch.lucene.queries.BinaryDocValuesContainsTermQuery;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.function.Predicate;

/**
 * Binary doc values over a {@link BytesWindow}. ES|QL reads a batch of documents in one call ({@link #tryRead}), and its term and
 * contains filters evaluate a run of documents in one pass ({@link #tryTermEqualIterator}, {@link #tryContainsIterator}). The Lucene
 * iterator, which moves one document at a time, is the fallback for both.
 */
final class ParquetBinaryDocValues extends BinaryDocValues implements BlockLoader.OptionalColumnAtATimeReader {

    /** The most documents that a filter evaluates at once: a filter evaluates from its target, so this bounds the read past a slice. */
    static final int FILTER_WINDOW = 4096;

    private final BytesWindow window;
    private int doc = -1;

    ParquetBinaryDocValues(BytesWindow window) {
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
    public BytesRef binaryValue() {
        return window.value(doc);
    }

    /** The window that this iterator reads through, for the tests. */
    BytesWindow window() {
        return window;
    }

    /**
     * The values of the documents {@code docs[offset..]} as a block. The documents are in order, and the window reads them in one call
     * for each row group they touch, each page decoded once. When they lie in one row group, the reader's block is returned as it is:
     * as ordinals into the dictionary of the column chunk when its pages are dictionary pages, so that a consumer that groups or
     * filters works on a distinct value once. Documents of several row groups are merged into one block.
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
        // a column of single values only: the multi-valued framing, and a numeric view of a string, are not served here
        if (count <= 0 || binaryMultiValuedFormat || toDouble != null || toInt) {
            return null;
        }
        BlockFactory compute = ParquetBlocks.computeFactory(factory);
        List<Block> runs = window.readRuns(docs, offset, count, compute != null ? compute : window.blockFactory());
        try {
            if (compute != null && runs.size() == 1 && (runs.get(0) instanceof BytesRefBlock || runs.get(0).areAllValuesNull())) {
                Block run = runs.get(0);
                // the caller owns it now
                runs.clear();
                return run;
            }
            BlockLoader.Block ordinals = mergeOrdinals(runs, count, factory);
            return ordinals != null ? ordinals : copy(runs, count, factory);
        } finally {
            Releasables.close(runs);
        }
    }

    /**
     * Merges the blocks of several row groups into ordinals over one dictionary of the distinct values that they use, or returns
     * {@code null} when one of them has no dictionary. A block whose documents hold one value is a constant, and a block of documents
     * that hold nothing is a block of nulls.
     */
    private static BlockLoader.Block mergeOrdinals(List<Block> runs, int count, BlockLoader.BlockFactory factory) {
        for (Block run : runs) {
            if (run.areAllValuesNull()) {
                continue;
            }
            if ((run instanceof BytesRefBlock strings && strings.asOrdinals() != null) == false) {
                return null;
            }
        }
        BytesRefHash distinct = new BytesRefHash();
        try {
            int[] ordinals = new int[count];
            int[] valueCounts = null;
            int values = 0;
            int position = 0;
            BytesRef scratch = new BytesRef();
            for (Block run : runs) {
                if (run.areAllValuesNull()) {
                    if (valueCounts == null) {
                        valueCounts = new int[count];
                        Arrays.fill(valueCounts, 0, position, 1);
                    }
                    position += run.getPositionCount();
                    continue;
                }
                OrdinalBytesRefBlock block = ((BytesRefBlock) run).asOrdinals();
                IntBlock entries = block.getOrdinalsBlock();
                int[] map = new int[block.getDictionaryVector().getPositionCount()];
                Arrays.fill(map, -1);
                for (int i = 0; i < run.getPositionCount(); i++, position++) {
                    if (entries.isNull(i)) {
                        if (valueCounts == null) {
                            valueCounts = new int[count];
                            Arrays.fill(valueCounts, 0, position, 1);
                        }
                        continue;
                    }
                    if (valueCounts != null) {
                        valueCounts[position] = 1;
                    }
                    int entry = entries.getInt(NumericWindow.singleValueIndex(entries, i));
                    int id = map[entry];
                    if (id < 0) {
                        id = distinct.add(block.getDictionaryVector().getBytesRef(entry, scratch));
                        if (id < 0) {
                            id = -id - 1;
                        }
                        map[entry] = id;
                    }
                    ordinals[values++] = id;
                }
            }
            if (values == 0) {
                return factory.constantNulls(count);
            }
            int size = distinct.size();
            if (size == 1 && valueCounts == null) {
                return factory.constantBytes(BytesRef.deepCopyOf(distinct.get(0, scratch)), count);
            }
            BytesRef[] dictionary = new BytesRef[size];
            for (int id = 0; id < size; id++) {
                dictionary[id] = BytesRef.deepCopyOf(distinct.get(id, new BytesRef()));
            }
            return factory.buildOrdinalBytesRefDirect(ordinals, values, valueCounts, count, dictionary, size);
        } finally {
            distinct.close();
        }
    }

    private static BlockLoader.Block copy(List<Block> runs, int count, BlockLoader.BlockFactory factory) {
        BytesRef scratch = new BytesRef();
        try (BlockLoader.BytesRefBuilder builder = factory.bytesRefs(count)) {
            for (Block run : runs) {
                if (run.areAllValuesNull()) {
                    for (int i = 0; i < run.getPositionCount(); i++) {
                        builder.appendNull();
                    }
                    continue;
                }
                if (run instanceof BytesRefBlock == false) {
                    throw new IllegalStateException("cannot serve binary doc values from a [" + run.getClass().getSimpleName() + "]");
                }
                BytesRefBlock strings = (BytesRefBlock) run;
                for (int i = 0; i < strings.getPositionCount(); i++) {
                    if (strings.isNull(i)) {
                        builder.appendNull();
                    } else {
                        builder.appendBytesRef(strings.getBytesRef(NumericWindow.singleValueIndex(strings, i), scratch));
                    }
                }
            }
            return builder.build();
        }
    }

    @Override
    public DocIdSetIterator tryTermEqualIterator(BytesRef term) {
        BytesRef copy = BytesRef.deepCopyOf(term);
        return filterIterator(copy::bytesEquals);
    }

    @Override
    public DocIdSetIterator tryContainsIterator(BytesRef containsTerm) {
        BytesRef copy = BytesRef.deepCopyOf(containsTerm);
        return filterIterator(value -> BinaryDocValuesContainsTermQuery.contains(value, copy));
    }

    /**
     * A two-phase iterator whose {@code matches} is backed by a filter of the window: at a document outside the documents that it has
     * evaluated, it evaluates the predicate over the next {@link #FILTER_WINDOW} documents of the row group in one pass, and answers
     * from the selection after that. Lucene drives the approximation within the caller's slice, so the read past the slice is
     * bounded by the window.
     */
    private DocIdSetIterator filterIterator(Predicate<BytesRef> predicate) {
        DocIdSetIterator approximation = DocIdSetIterator.all(window.maxDoc());
        return TwoPhaseIterator.asDocIdSetIterator(new TwoPhaseIterator(approximation) {
            private final FixedBitSet selected = new FixedBitSet(FILTER_WINDOW);
            private final int[] matches = new int[FILTER_WINDOW];
            private int from;
            private int to;

            @Override
            public boolean matches() throws IOException {
                int target = approximation.docID();
                if (target < from || target >= to) {
                    from = target;
                    to = Math.min(window.groupEndDoc(target), target + FILTER_WINDOW);
                    selected.clear();
                    int found = window.filterBytes(from, to, predicate, matches);
                    for (int i = 0; i < found; i++) {
                        selected.set(matches[i]);
                    }
                }
                return selected.get(target - from);
            }

            @Override
            public float matchCost() {
                return 10;
            }
        });
    }
}
