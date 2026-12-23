/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.indexed;

import org.apache.lucene.codecs.PostingsReaderBase;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.string.DictionaryStringColumnReader;
import org.elasticsearch.columnar.string.StringColumnMetadata;
import org.elasticsearch.columnar.string.StringColumnReader;

import java.io.IOException;

/**
 * The inverted index of an indexed column: its terms in term order, and the documents of each. A term is named by its
 * ordinal in {@code [0, numTerms())}, which is one less than the ordinal the column stores for it, as the stored ones
 * start above the reserved null.
 *
 * <p>Terms are not analyzed, so a document holds a term when one of its values is that term, and a document holds it
 * once however many of its values are.
 *
 * <p>Not thread safe, as the column reader it comes with is not.
 */
public final class IndexedColumnReader {

    private final DictionaryStringColumnReader dictionary;
    private final TermStateReader states;
    private final PostingsReaderBase postings;
    private final FieldInfo fieldInfo;
    private final IndexedColumnMetadata metadata;
    private final int docCount;

    IndexedColumnReader(
        IndexedColumnMetadata metadata,
        StringColumnReader values,
        IndexInput terms,
        IndexInput navigation,
        PostingsReaderBase postings,
        FieldInfo fieldInfo
    ) throws IOException {
        this.metadata = metadata;
        this.docCount = metadata.values().numDocsWithField();
        this.postings = postings;
        this.fieldInfo = fieldInfo;
        if (metadata.numTerms() == 0) {
            this.dictionary = null;
            this.states = null;
        } else {
            this.dictionary = (DictionaryStringColumnReader) values;
            this.states = new TermStateReader(terms, metadata, navigation, postings, fieldInfo);
        }
    }

    /** The terms in the column. */
    public int numTerms() {
        return metadata.numTerms();
    }

    /** The documents that hold a value, and so a term. */
    public int docCount() {
        return docCount;
    }

    /** What the values would occupy stored plainly, which a merge sums to size the column it writes. */
    public long valueBytes() {
        return metadata.values().valueBytes();
    }

    /** The documents each term is in, summed over the terms. */
    public long sumDocFreq() {
        return metadata.sumDocFreq();
    }

    /** The term {@code ord}, written to {@code dst}. */
    public BytesRef term(int ord, BytesRef dst) throws IOException {
        return dictionary.termAt(ord + StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL, dst);
    }

    /** The ordinal of {@code term}, or {@code -1} when the column has no such term. */
    public int ordinalOf(BytesRef term) throws IOException {
        if (dictionary == null) {
            return -1;
        }
        final int ordinal = dictionary.ordinalOf(term);
        return ordinal < 0 ? -1 : ordinal - StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL;
    }

    /** The ordinal of the first term at or after {@code term}, or {@code numTerms()} when none is. */
    public int ceilingOrdinal(BytesRef term) throws IOException {
        if (dictionary == null) {
            return 0;
        }
        return dictionary.ceilingOrdinal(term) - StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL;
    }

    /** The documents term {@code ord} is in. */
    public int docFreq(int ord) throws IOException {
        return states.state(ord).docFreq;
    }

    /** The documents term {@code ord} is in, in order, reusing {@code reuse} where it is one this reader returned. */
    public PostingsEnum postings(int ord, PostingsEnum reuse) throws IOException {
        return postings.postings(fieldInfo, states.state(ord), reuse, PostingsEnum.NONE);
    }
}
