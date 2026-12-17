/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.codecs.FieldsProducer;
import org.apache.lucene.index.BaseTermsEnum;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.ImpactsEnum;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.columnar.string.StringColumnSource;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.IdFieldMapper;

import java.io.IOException;
import java.util.Iterator;
import java.util.Set;

/**
 * Produces the {@code _id} terms of a strict columnar segment from the {@code _id} doc values column, which keeps Bloom filters
 * of its chunks, instead of from an inverted index.
 *
 * <p>The terms are not enumerable in order: the enum only supports {@link TermsEnum#seekExact(BytesRef)} and
 * {@link TermsEnum#postings}, which is what soft updates and id lookups use, and says so through
 * {@link TermsEnum#preferSeekExact()}. An ordered seek finds the end, as in an empty dictionary. A seek probes the filters of
 * the chunks and reads the values of those that may hold the term, so an absent id costs the probes alone. The terms report no
 * statistics, as they cannot be iterated.
 */
final class ColumnarIdFieldsProducer extends FieldsProducer {

    private static final Set<String> FIELD_NAMES = Set.of(IdFieldMapper.NAME);

    private final FieldInfos fieldInfos;
    private final DocValuesProducer docValuesProducer;

    ColumnarIdFieldsProducer(FieldInfos fieldInfos, DocValuesProducer docValuesProducer) {
        this.fieldInfos = fieldInfos;
        this.docValuesProducer = docValuesProducer;
    }

    @Override
    public Iterator<String> iterator() {
        return FIELD_NAMES.iterator();
    }

    @Override
    public int size() {
        return FIELD_NAMES.size();
    }

    @Override
    public Terms terms(String field) {
        assert FIELD_NAMES.contains(field) : field;
        return new Terms() {
            @Override
            public TermsEnum iterator() {
                return new IdTermsEnum();
            }

            @Override
            public long size() {
                return 0;
            }

            @Override
            public long getSumTotalTermFreq() {
                return 0;
            }

            @Override
            public long getSumDocFreq() {
                return 0;
            }

            @Override
            public int getDocCount() {
                return 0;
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
        };
    }

    @Override
    public void checkIntegrity() {}

    @Override
    public void close() throws IOException {
        IOUtils.close(docValuesProducer);
    }

    /**
     * Seeks an id in the column. The column's reader holds its page buffers, so an enum serves one seek at a time, and the
     * postings of a seek are only valid until the next one, as for any {@link TermsEnum}.
     */
    private final class IdTermsEnum extends BaseTermsEnum {

        private StringColumnReader column;
        private boolean opened;

        /** The term the last seek found, or null; and the matches that seek has already stepped into. */
        private BytesRef term;
        private DocIdSetIterator matches;
        private int firstDoc = -1;

        @Nullable
        private StringColumnReader column() throws IOException {
            if (opened == false) {
                opened = true;
                final FieldInfo info = fieldInfos.fieldInfo(IdFieldMapper.NAME);
                final BinaryDocValues values = info == null ? null : docValuesProducer.getBinary(info);
                if (values instanceof StringColumnSource source) {
                    column = source.reader();
                } else {
                    assert values == null : "_id doc values of a columnar index are a column, not [" + values + "]";
                }
            }
            return column;
        }

        @Override
        public boolean seekExact(BytesRef text) throws IOException {
            term = null;
            matches = null;
            final StringColumnReader reader = column();
            if (reader == null) {
                return false;
            }
            final DocIdSetIterator found = reader.matchTerm(text);
            final int doc = found.nextDoc();
            if (doc == DocIdSetIterator.NO_MORE_DOCS) {
                return false;
            }
            term = BytesRef.deepCopyOf(text);
            matches = found;
            firstDoc = doc;
            return true;
        }

        @Override
        public BytesRef term() {
            assert term != null : "not positioned";
            return term;
        }

        @Override
        public PostingsEnum postings(PostingsEnum reuse, int flags) throws IOException {
            assert term != null : "not positioned";
            // The seek stepped into the first match; a second request for the same seek has to search again.
            final DocIdSetIterator iterator;
            final int first;
            if (matches != null) {
                iterator = matches;
                first = firstDoc;
                matches = null;
            } else {
                iterator = column().matchTerm(term);
                first = iterator.nextDoc();
            }
            return new MatchesPostings(iterator, first);
        }

        @Override
        public boolean preferSeekExact() {
            return true;
        }

        @Override
        public BytesRef next() {
            // Nothing to enumerate: callers that start with next() find an empty dictionary.
            return null;
        }

        @Override
        public SeekStatus seekCeil(BytesRef text) {
            // There are no enumerable terms, which is what an ordered seek, such as Lucene's CheckIndex or an automaton
            // intersection makes, sees: the end. Anything that needs an id uses seekExact.
            term = null;
            matches = null;
            return SeekStatus.END;
        }

        @Override
        public long ord() {
            throw unsupported();
        }

        @Override
        public void seekExact(long ord) {
            throw unsupported();
        }

        @Override
        public int docFreq() {
            // At least one document holds the term; how many is only known by iterating its postings.
            return 1;
        }

        @Override
        public long totalTermFreq() {
            return docFreq();
        }

        @Override
        public ImpactsEnum impacts(int flags) {
            throw unsupported();
        }
    }

    /** The documents of a seek, the first of which the seek has already found. */
    private static final class MatchesPostings extends PostingsEnum {

        private final DocIdSetIterator matches;
        private final int firstDoc;
        private int doc = -1;

        MatchesPostings(DocIdSetIterator matches, int firstDoc) {
            this.matches = matches;
            this.firstDoc = firstDoc;
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() throws IOException {
            if (doc == -1) {
                doc = firstDoc;
            } else if (doc != NO_MORE_DOCS) {
                doc = matches.nextDoc();
            }
            return doc;
        }

        @Override
        public int advance(int target) throws IOException {
            return slowAdvance(target);
        }

        @Override
        public long cost() {
            return matches.cost();
        }

        @Override
        public int freq() {
            return 1;
        }

        @Override
        public int nextPosition() {
            return -1;
        }

        @Override
        public int startOffset() {
            return -1;
        }

        @Override
        public int endOffset() {
            return -1;
        }

        @Override
        public BytesRef getPayload() {
            return null;
        }
    }

    private static UnsupportedOperationException unsupported() {
        return new UnsupportedOperationException(
            "the _id terms of a columnar index are not ordered or enumerable, only seekExact is supported"
        );
    }
}
