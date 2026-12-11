/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.BaseTermsEnum;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.ImpactsEnum;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MultiTerms;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.ReaderSlice;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.columnar.string.StringColumnSource;
import org.elasticsearch.columnar.string.ValueStream;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * A {@link Terms} over the sorted term lists that ColumNAR string columns keep per segment: the dictionary and the
 * summary. It exists so the terms enum API can answer for a keyword field that has no inverted index and no
 * sorted-set doc values, without reading any column values.
 *
 * <p>The answer may be partial. Both lists hold the frequent terms of a segment. A value the dictionary does not
 * name, or one a merged summary dropped, is not here, and a segment whose binary doc values are not a ColumNAR
 * string column contributes nothing. {@link #isComplete} says whether a given reader is in fact missing nothing.
 * Callers must only ask for this when the user opted in, and must report the result as incomplete unless it is.
 *
 * <p>The lists can also hold terms that no live document has. The columnar merge reuses its inputs' dictionaries before
 * it considers deletions, so a term whose last document was deleted stays in the dictionary, and in the ones merged from
 * it, even after a force merge. An inverted index or sorted-set field drops such a term when it merges, so this differs
 * from them. A deleted value can therefore still be suggested. Extra terms never hide a live one, so {@link #isComplete}
 * is unaffected, and the result is already one the caller accepted as approximate.
 *
 * <p>Built on {@link MultiTerms} for the same reason as {@link SortedSetDocValuesTerms}: it merges the segments'
 * sorted lists lazily and drops terms that several of them hold, so no global structure is built up front. Prefix
 * matching and {@code search_after} come from the default {@link Terms#intersect}, which seeks into each list by
 * bisection.
 */
final class ColumnarVocabularyTerms extends Terms {

    /**
     * Terms of {@code field} across all segments of {@code reader}, or null when no segment has a term list for it,
     * which the terms enum API reads as "the field has no terms on this shard".
     */
    static Terms getTerms(IndexReader reader, String field) throws IOException {
        final List<Terms> terms = new ArrayList<>();
        final List<ReaderSlice> slices = new ArrayList<>();
        final List<LeafReaderContext> leaves = reader.leaves();
        for (int leafIdx = 0; leafIdx < leaves.size(); leafIdx++) {
            final LeafReaderContext ctx = leaves.get(leafIdx);
            final BinaryDocValues values = ctx.reader().getBinaryDocValues(field);
            if (values instanceof StringColumnSource source) {
                final StringColumnReader column = source.reader();
                add(column.dictionaryTerms(), terms, slices, ctx, leafIdx);
                add(column.summaryTerms(), terms, slices, ctx, leafIdx);
            }
        }
        if (terms.isEmpty()) {
            return null;
        }
        if (terms.size() == 1) {
            return terms.get(0);
        }
        return new MultiTerms(terms.toArray(Terms[]::new), slices.toArray(ReaderSlice[]::new));
    }

    /**
     * Whether {@link #getTerms} lists every value of {@code field} on this reader, so a caller can tell a result that
     * is the whole answer from one that holds only the frequent terms. True only when every segment that has the
     * field proves it: see {@link StringColumnReader#namesEveryValue}. A segment that has the field but no ColumNAR
     * string column to ask, such as one written in another binary layout, cannot prove it and makes the answer false.
     * A segment without the field has nothing to leave out.
     */
    static boolean isComplete(IndexReader reader, String field) throws IOException {
        for (LeafReaderContext ctx : reader.leaves()) {
            final BinaryDocValues values = ctx.reader().getBinaryDocValues(field);
            if (values instanceof StringColumnSource source) {
                if (source.reader().namesEveryValue() == false) {
                    return false;
                }
            } else if (values != null) {
                return false;
            } else {
                final FieldInfo info = ctx.reader().getFieldInfos().fieldInfo(field);
                if (info != null && info.getDocValuesType() != DocValuesType.NONE) {
                    // The field has doc values here but they are not a column we can read, so nothing can be proven.
                    return false;
                }
            }
        }
        return true;
    }

    private static void add(ValueStream.Reader list, List<Terms> terms, List<ReaderSlice> slices, LeafReaderContext ctx, int leafIdx) {
        if (list != null && list.numValues() > 0) {
            terms.add(new ColumnarVocabularyTerms(list));
            slices.add(new ReaderSlice(ctx.docBase, ctx.reader().maxDoc(), leafIdx));
        }
    }

    private final ValueStream.Reader list;

    private ColumnarVocabularyTerms(ValueStream.Reader list) {
        this.list = list;
    }

    @Override
    public TermsEnum iterator() {
        return new VocabularyTermsEnum(list);
    }

    @Override
    public long size() {
        return list.numValues();
    }

    @Override
    public long getSumTotalTermFreq() {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getSumDocFreq() {
        throw new UnsupportedOperationException();
    }

    @Override
    public int getDocCount() {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean hasFreqs() {
        return false;
    }

    @Override
    public boolean hasOffsets() {
        return false;
    }

    @Override
    public boolean hasPositions() {
        return false;
    }

    @Override
    public boolean hasPayloads() {
        return false;
    }

    /**
     * Walks a list that is sorted by unsigned bytes and holds each term once. Seeking bisects the list, so a prefix
     * lookup reads a logarithmic number of terms and then only the terms it returns.
     */
    private static final class VocabularyTermsEnum extends BaseTermsEnum {
        private final ValueStream.Reader list;
        private final long numTerms;
        private final BytesRef scratch = new BytesRef();
        private final BytesRefBuilder current = new BytesRefBuilder();
        /** The position of {@link #current} in the list, -1 before the first term and {@code numTerms} past the last. */
        private long position = -1;

        VocabularyTermsEnum(ValueStream.Reader list) {
            this.list = list;
            this.numTerms = list.numValues();
        }

        @Override
        public BytesRef next() throws IOException {
            if (position >= numTerms - 1) {
                position = numTerms;
                return null;
            }
            load(position + 1);
            return current.get();
        }

        @Override
        public SeekStatus seekCeil(BytesRef text) throws IOException {
            long low = 0;
            long high = numTerms;
            // Lowest position whose term is >= text.
            while (low < high) {
                final long mid = (low + high) >>> 1;
                list.get(mid, scratch);
                if (scratch.compareTo(text) < 0) {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            if (low >= numTerms) {
                position = numTerms;
                return SeekStatus.END;
            }
            load(low);
            return current.get().equals(text) ? SeekStatus.FOUND : SeekStatus.NOT_FOUND;
        }

        @Override
        public void seekExact(long ord) throws IOException {
            if (ord < 0 || ord >= numTerms) {
                throw new IllegalArgumentException("ord [" + ord + "] is out of [0, " + numTerms + ")");
            }
            load(ord);
        }

        private void load(long newPosition) throws IOException {
            list.get(newPosition, scratch);
            current.copyBytes(scratch);
            position = newPosition;
        }

        @Override
        public BytesRef term() {
            return current.get();
        }

        @Override
        public long ord() {
            return position;
        }

        /** Every listed term stands for at least one document, which is all the terms enum merge asks of it. */
        @Override
        public int docFreq() {
            return 1;
        }

        @Override
        public long totalTermFreq() {
            return 1;
        }

        @Override
        public PostingsEnum postings(PostingsEnum reuse, int flags) {
            throw new UnsupportedOperationException("a term list has no postings");
        }

        @Override
        public ImpactsEnum impacts(int flags) {
            throw new UnsupportedOperationException("a term list has no postings");
        }
    }
}
