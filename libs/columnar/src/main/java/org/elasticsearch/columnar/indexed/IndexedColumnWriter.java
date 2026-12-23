/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.indexed;

import org.apache.lucene.codecs.BlockTermState;
import org.apache.lucene.codecs.PushPostingsWriterBase;
import org.apache.lucene.index.DocIDMerger;
import org.apache.lucene.index.DocsWithFieldSet;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.MergeState;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.BytesRefHash;
import org.apache.lucene.util.IOSupplier;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.PriorityQueue;
import org.elasticsearch.columnar.string.StringColumnMetadata;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnValues;
import org.elasticsearch.columnar.string.StringColumnWriter;
import org.elasticsearch.columnar.string.ValueStream;
import org.elasticsearch.columnar.substrate.ColumnOutputs;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Writes the indexed columns of a segment. The terms of each go to a dictionary, in term order, as the terms of a dictionary
 * column do; each term's doc list goes through the postings format, and its state, which says where the doc list is, to the
 * terms file. The values are then written as ordinals of that dictionary, so the column is read as a dictionary column and
 * its terms are an index.
 *
 * <p>Two ways in. A flush {@link #writeInverted inverts} the values it is handed. A merge of columns that are all indexed
 * reads each one's terms and doc lists instead, through {@link #mergeTerms}, so no value is read until the terms are
 * settled, and no term is held.
 *
 * <p>One column is written at a time, as the postings format writes one field at a time.
 */
public final class IndexedColumnWriter implements Closeable {

    private final PushPostingsWriterBase postings;
    private final PostingsOutputTracker tracker;
    private final IndexOutput terms;
    private final PostingsCodec codec = PostingsCodec.CURRENT;

    /**
     * @param terms the terms file, positioned just past its header; the postings format writes its own header there
     */
    public IndexedColumnWriter(SegmentWriteState state, IndexOutput terms) throws IOException {
        this.terms = terms;
        this.tracker = new PostingsOutputTracker(state.directory);
        final SegmentWriteState postingsState = PostingsCodec.writeState(state, tracker);
        final PushPostingsWriterBase postings = codec.newWriter(postingsState);
        boolean success = false;
        try {
            postings.init(terms, postingsState);
            success = true;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(postings);
            }
        }
        this.postings = postings;
    }

    /** Begins a column, whose terms are added to the result in term order. */
    public Column newColumn(FieldInfo field, ColumnOutputs outputs) {
        return new Column(PostingsCodec.fieldInfo(field.name, field.number), outputs);
    }

    /** Closes the postings files, which finishes them. The terms file is the caller's. */
    @Override
    public void close() throws IOException {
        postings.close();
    }

    /** The terms of one column on their way to the files. */
    public final class Column {

        private final FieldInfo fieldInfo;
        private final ValueStream.Writer dictionary;
        private final TermStateWriter states;
        private final Map<String, Long> postingsBefore;

        private Column(FieldInfo fieldInfo, ColumnOutputs outputs) {
            this.fieldInfo = fieldInfo;
            this.dictionary = StringColumnWriter.newDictionaryWriter(outputs);
            this.states = new TermStateWriter(terms, outputs.navigation(), postings, fieldInfo);
            this.postingsBefore = tracker.positions();
            postings.setField(fieldInfo);
        }

        /**
         * Adds the next term, which sorts after the one before, with the documents that hold it in increasing order.
         *
         * @return how many documents hold it, or 0 when none does, in which case the term is not added
         */
        public int add(BytesRef term, DocIdSetIterator docs) throws IOException {
            int doc = docs.nextDoc();
            if (doc == DocIdSetIterator.NO_MORE_DOCS) {
                return 0;
            }
            postings.startTerm(null);
            int docFreq = 0;
            for (; doc != DocIdSetIterator.NO_MORE_DOCS; doc = docs.nextDoc()) {
                // DOCS only: no frequency to give.
                postings.startDoc(doc, -1);
                postings.finishDoc();
                docFreq++;
            }
            // A new state each time, as the postings format keeps the one before it to encode the next as a delta.
            final BlockTermState state = postings.newTermState();
            state.docFreq = docFreq;
            state.totalTermFreq = -1;
            postings.finishTerm(state);
            states.add(docFreq, state);
            dictionary.add(term);
            return docFreq;
        }

        /** The terms added. */
        public int numTerms() {
            return states.numTerms();
        }

        /** Ends the dictionary, which has to be done before the values are written against it. */
        public ValueStream.Metadata finishDictionary() throws IOException {
            return states.numTerms() == 0 ? ValueStream.Metadata.empty() : dictionary.finish();
        }

        /** The column's metadata, once its values are written; {@code values} is empty when no term was added. */
        public IndexedColumnMetadata complete(StringColumnMetadata values) throws IOException {
            if (states.numTerms() == 0) {
                return IndexedColumnMetadata.empty(values);
            }
            return new IndexedColumnMetadata(
                values,
                codec.id(),
                states.numTerms(),
                states.sumDocFreq(),
                states.offset(),
                states.length(),
                TermStateWriter.BLOCK,
                states.finish(),
                List.copyOf(tracker.rangesSince(postingsBefore))
            );
        }
    }

    /**
     * Inverts the values of a flush: every distinct value becomes a term, and the documents holding it its doc list.
     * Holds the terms, a term id for every slot and a document for every posting on the heap while it does, as the indexing
     * buffer they come from does.
     *
     * @param cursors supplies the column's slots; called once. A null slot is an error, as an index has no term for it
     */
    public IndexedColumnMetadata writeInverted(
        FieldInfo field,
        int maxDoc,
        IOSupplier<StringColumnValues> cursors,
        StringColumnOptions options,
        ColumnOutputs outputs,
        IndexOutput skipIndex,
        int blockWindowSize
    ) throws IOException {
        final Inversion inversion = Inversion.of(field, cursors.get());
        final Column column = newColumn(field, outputs);
        final StringColumnValues.Totals totals;
        final DocsWithFieldSet docsWithField;
        final int numTerms = inversion.numTerms();
        if (inversion.numSlots == 0) {
            // A document that holds no slot is not one the column holds.
            totals = new StringColumnValues.Totals(0, 0, 0, -1, -1, true);
            docsWithField = new DocsWithFieldSet();
        } else {
            totals = new StringColumnValues.Totals(
                inversion.numDocs,
                inversion.numSlots,
                0,
                inversion.minLength,
                inversion.maxLength,
                inversion.oneSlotADocument
            );
            docsWithField = inversion.docsWithField;
        }
        final BytesRef term = new BytesRef();
        final PostingsRange range = new PostingsRange();
        for (int ord = 0; inversion.numSlots > 0 && ord < numTerms; ord++) {
            inversion.term(ord, term);
            column.add(term, range.of(inversion.postings, inversion.postingsStart[ord], inversion.postingsStart[ord + 1]));
        }
        final ValueStream.Metadata dictionary = column.finishDictionary();
        final StringColumnMetadata values = StringColumnWriter.writeIndexed(
            maxDoc,
            totals,
            inversion.valueBytes,
            docsWithField,
            inversion::replay,
            dictionary,
            numTerms,
            options,
            outputs,
            skipIndex,
            blockWindowSize
        );
        return column.complete(values);
    }

    /** One input of a merge: its index, and how its documents are numbered in the merged segment. */
    public record MergeInput(int position, IndexedColumnReader index, MergeState.DocMap docMap) {}

    /**
     * Writes the terms of a merge of indexed columns to {@code column}, term by term: the inputs' dictionaries are read in
     * step, and for each distinct term the doc lists of the inputs that have it are merged, mapped to the merged documents.
     * A term none of whose documents survives is left out.
     *
     * @param inputs         the inputs, in the order the merge numbers them
     * @param needsIndexSort whether the merged documents are not in input order
     * @param positions      the number of inputs the merge has in all, of which {@code inputs} are those holding the column
     * @return for each input, by its {@link MergeInput#position()}, what each of its stored ordinals becomes in the merged
     *         column; null for a position that is not one of {@code inputs}
     */
    public int[][] mergeTerms(Column column, List<MergeInput> inputs, boolean needsIndexSort, int positions) throws IOException {
        final int[][] ordinalMaps = new int[positions][];
        final List<TermCursor> cursors = new ArrayList<>(inputs.size());
        for (MergeInput input : inputs) {
            ordinalMaps[input.position()] = new int[input.index().numTerms() + StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL];
            final TermCursor cursor = new TermCursor(input);
            if (cursor.next()) {
                cursors.add(cursor);
            }
        }
        final PriorityQueue<TermCursor> queue = new PriorityQueue<>(Math.max(1, cursors.size())) {
            @Override
            protected boolean lessThan(TermCursor a, TermCursor b) {
                return a.term.compareTo(b.term) < 0;
            }
        };
        cursors.forEach(queue::add);
        final BytesRefBuilder current = new BytesRefBuilder();
        final List<TermCursor> matching = new ArrayList<>();
        final MergedDocs merged = new MergedDocs();
        while (queue.size() > 0) {
            current.copyBytes(queue.top().term);
            matching.clear();
            while (queue.size() > 0 && queue.top().term.equals(current.get())) {
                matching.add(queue.pop());
            }
            // The merger numbers documents in the order of its subs unless the merge sorts, so they follow the inputs.
            matching.sort(Comparator.comparingInt(cursor -> cursor.input.position()));
            final List<PostingsSub> subs = new ArrayList<>(matching.size());
            for (TermCursor cursor : matching) {
                subs.add(cursor.postings());
            }
            final int docFreq = column.add(current.get(), merged.reset(DocIDMerger.of(subs, needsIndexSort)));
            if (docFreq > 0) {
                final int mergedOrdinal = column.numTerms() - 1 + StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL;
                for (TermCursor cursor : matching) {
                    ordinalMaps[cursor.input.position()][cursor.ord + StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL] = mergedOrdinal;
                }
            }
            for (TermCursor cursor : matching) {
                if (cursor.next()) {
                    queue.add(cursor);
                }
            }
        }
        return ordinalMaps;
    }

    /** One input's terms, in order. */
    private static final class TermCursor {
        final MergeInput input;
        final BytesRef term = new BytesRef();
        int ord = -1;
        private PostingsEnum reuse;

        TermCursor(MergeInput input) {
            this.input = input;
        }

        boolean next() throws IOException {
            if (++ord >= input.index().numTerms()) {
                return false;
            }
            input.index().term(ord, term);
            return true;
        }

        PostingsSub postings() throws IOException {
            reuse = input.index().postings(ord, reuse);
            return new PostingsSub(input.docMap(), reuse);
        }
    }

    /** A doc list, in the documents of its input; the merger maps them and drops those that did not survive. */
    private static final class PostingsSub extends DocIDMerger.Sub {
        private final PostingsEnum postings;

        PostingsSub(MergeState.DocMap docMap, PostingsEnum postings) {
            super(docMap);
            this.postings = postings;
        }

        @Override
        public int nextDoc() throws IOException {
            return postings.nextDoc();
        }
    }

    /** The merged doc list of a term as the iterator the postings format is written from. */
    private static final class MergedDocs extends DocIdSetIterator {
        private DocIDMerger<PostingsSub> merger;
        private int doc = -1;

        MergedDocs reset(DocIDMerger<PostingsSub> merger) {
            this.merger = merger;
            this.doc = -1;
            return this;
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() throws IOException {
            final PostingsSub sub = merger.next();
            return doc = sub == null ? NO_MORE_DOCS : sub.mappedDocID;
        }

        @Override
        public int advance(int target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long cost() {
            return Long.MAX_VALUE;
        }
    }

    /** A doc list held in an array. */
    private static final class PostingsRange extends DocIdSetIterator {
        private int[] docs;
        private int at;
        private int end;
        private int doc = -1;

        PostingsRange of(int[] docs, int from, int to) {
            this.docs = docs;
            this.at = from;
            this.end = to;
            this.doc = -1;
            return this;
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() {
            return doc = at < end ? docs[at++] : NO_MORE_DOCS;
        }

        @Override
        public int advance(int target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long cost() {
            return end - at;
        }
    }

    /**
     * What one pass over the values of a flush finds: the terms with an id each, the id of every slot, and, once the terms
     * are sorted, the documents of every term. Replays the column from them so the values are read once.
     */
    private static final class Inversion {
        private final BytesRefHash hash = new BytesRefHash();
        private final DocsWithFieldSet docsWithField = new DocsWithFieldSet();
        private int[] docs = new int[16];
        private int[] counts = new int[16];
        private int numDocs;
        private int[] slotTerms = new int[64];
        private int numSlots;
        private long valueBytes;
        private int minLength = Integer.MAX_VALUE;
        private int maxLength = -1;
        private boolean oneSlotADocument = true;
        /** Per term id, the documents it is in and the last document counted for it. */
        private int[] docFreq = new int[16];
        private int[] lastDoc = new int[16];
        /** The term ids in term order, and each term id's place in it. */
        private int[] sortedIds;
        private int[] ordOfId;
        /** The doc list of the term in place {@code ord} is {@code postings[postingsStart[ord]..postingsStart[ord + 1])}. */
        private int[] postings;
        private int[] postingsStart;

        static Inversion of(FieldInfo field, StringColumnValues values) throws IOException {
            final Inversion inversion = new Inversion();
            inversion.read(field, values);
            inversion.sort();
            return inversion;
        }

        private void read(FieldInfo field, StringColumnValues values) throws IOException {
            for (int doc = values.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = values.nextDoc()) {
                docsWithField.add(doc);
                final int count = values.valueCount();
                docs = ArrayUtil.grow(docs, numDocs + 1);
                counts = ArrayUtil.grow(counts, numDocs + 1);
                docs[numDocs] = doc;
                counts[numDocs++] = count;
                oneSlotADocument &= count == 1;
                for (int i = 0; i < count; i++) {
                    values.nextValue();
                    final BytesRef value = values.value();
                    if (value == null) {
                        throw new IllegalStateException(
                            "field [" + field.name + "] holds a null slot, which an indexed column cannot hold"
                        );
                    }
                    int id = hash.add(value);
                    if (id >= 0) {
                        docFreq = ArrayUtil.grow(docFreq, id + 1);
                        lastDoc = ArrayUtil.grow(lastDoc, id + 1);
                        docFreq[id] = 0;
                        lastDoc[id] = -1;
                    } else {
                        id = -id - 1;
                    }
                    if (lastDoc[id] != doc) {
                        lastDoc[id] = doc;
                        docFreq[id]++;
                    }
                    if (numSlots == ArrayUtil.MAX_ARRAY_LENGTH) {
                        throw new IllegalStateException("field [" + field.name + "] holds too many slots to index at once");
                    }
                    slotTerms = ArrayUtil.grow(slotTerms, numSlots + 1);
                    slotTerms[numSlots++] = id;
                    valueBytes += value.length;
                    minLength = Math.min(minLength, value.length);
                    maxLength = Math.max(maxLength, value.length);
                }
            }
        }

        /** Orders the terms and lays the documents out by term, each term's in increasing order as the pass met them. */
        private void sort() {
            final int numTerms = hash.size();
            sortedIds = hash.sort();
            ordOfId = new int[numTerms];
            postingsStart = new int[numTerms + 1];
            for (int ord = 0; ord < numTerms; ord++) {
                ordOfId[sortedIds[ord]] = ord;
                postingsStart[ord + 1] = postingsStart[ord] + docFreq[sortedIds[ord]];
            }
            final int[] filled = ArrayUtil.copyOfSubArray(postingsStart, 0, numTerms);
            postings = new int[postingsStart[numTerms]];
            Arrays.fill(lastDoc, 0, numTerms, -1);
            int slot = 0;
            for (int d = 0; d < numDocs; d++) {
                for (int i = 0; i < counts[d]; i++) {
                    final int id = slotTerms[slot++];
                    if (lastDoc[id] != docs[d]) {
                        lastDoc[id] = docs[d];
                        postings[filled[ordOfId[id]]++] = docs[d];
                    }
                }
            }
        }

        int numTerms() {
            return hash.size();
        }

        void term(int ord, BytesRef dst) {
            hash.get(sortedIds[ord], dst);
        }

        /** The column's slots again, naming each by the ordinal its term takes in the dictionary. */
        StringColumnValues replay() {
            return new StringColumnValues() {
                private final BytesRef scratch = new BytesRef();
                private int doc = -1;
                private int d = -1;
                private int slot = -1;
                private int current;

                @Override
                public int docID() {
                    return doc;
                }

                @Override
                public int nextDoc() {
                    if (++d >= numDocs) {
                        return doc = NO_MORE_DOCS;
                    }
                    return doc = docs[d];
                }

                @Override
                public int valueCount() {
                    return counts[d];
                }

                @Override
                public int nullCount() {
                    return 0;
                }

                @Override
                public void nextValue() {
                    current = slotTerms[++slot];
                }

                @Override
                public int ordinal() {
                    return ordOfId[current] + StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL;
                }

                @Override
                public BytesRef value() {
                    return hash.get(current, scratch);
                }

                @Override
                public int advance(int target) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public long cost() {
                    return numDocs;
                }
            };
        }
    }
}
