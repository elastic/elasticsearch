/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.apache.lucene.index.BaseTermsEnum;
import org.apache.lucene.index.ImpactsEnum;
import org.apache.lucene.index.OrdTermState;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SlowImpactsEnum;
import org.apache.lucene.index.TermState;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.indexed.IndexedColumnReader;

import java.io.IOException;

/**
 * Walks the terms of an indexed column, which are in term order and numbered, so it supports every seek, and a seek by exact
 * match is a bisection of the dictionary.
 */
final class ColumnarIdTermsEnum extends BaseTermsEnum {

    private static final int UNPOSITIONED = -1;

    private final IndexedColumnReader index;
    private final int numTerms;
    private final BytesRef scratch = new BytesRef();
    private BytesRef term = scratch;
    /** The ordinal of the current term, {@link #UNPOSITIONED} before the first, and {@code numTerms} after the last. */
    private int ord = UNPOSITIONED;

    ColumnarIdTermsEnum(IndexedColumnReader index) {
        this.index = index;
        this.numTerms = index.numTerms();
    }

    @Override
    public BytesRef next() throws IOException {
        if (ord >= numTerms) {
            return null;
        }
        return position(ord + 1);
    }

    private BytesRef position(int newOrd) throws IOException {
        ord = newOrd;
        if (ord >= numTerms) {
            return null;
        }
        term = index.term(ord, scratch);
        return term;
    }

    @Override
    public SeekStatus seekCeil(BytesRef text) throws IOException {
        final int found = index.ceilingOrdinal(text);
        if (position(found) == null) {
            return SeekStatus.END;
        }
        return term.equals(text) ? SeekStatus.FOUND : SeekStatus.NOT_FOUND;
    }

    @Override
    public boolean seekExact(BytesRef text) throws IOException {
        final int found = index.ordinalOf(text);
        if (found < 0) {
            // Lucene leaves the position undefined after a miss.
            ord = numTerms;
            return false;
        }
        position(found);
        return true;
    }

    @Override
    public void seekExact(long ordinal) throws IOException {
        if (ordinal < 0 || ordinal >= numTerms) {
            throw new IllegalArgumentException("ord [" + ordinal + "] is out of [0, " + numTerms + ")");
        }
        position((int) ordinal);
    }

    @Override
    public void seekExact(BytesRef text, TermState state) throws IOException {
        position((int) ((OrdTermState) state).ord);
    }

    @Override
    public TermState termState() {
        assertPositioned();
        final OrdTermState state = new OrdTermState();
        state.ord = ord;
        return state;
    }

    @Override
    public BytesRef term() {
        assertPositioned();
        return term;
    }

    @Override
    public long ord() {
        assertPositioned();
        return ord;
    }

    @Override
    public int docFreq() throws IOException {
        assertPositioned();
        return index.docFreq(ord);
    }

    @Override
    public long totalTermFreq() throws IOException {
        return docFreq();
    }

    @Override
    public PostingsEnum postings(PostingsEnum reuse, int flags) throws IOException {
        assertPositioned();
        return index.postings(ord, reuse);
    }

    @Override
    public ImpactsEnum impacts(int flags) throws IOException {
        return new SlowImpactsEnum(postings(null, flags));
    }

    private void assertPositioned() {
        assert ord >= 0 && ord < numTerms : "not positioned on a term, ord [" + ord + "] of [" + numTerms + "]";
    }
}
