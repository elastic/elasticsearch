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
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.IOUtils;
import org.elasticsearch.columnar.string.StringColumnReader;

import java.io.Closeable;
import java.io.IOException;

/**
 * What a segment's indexed columns share on the read side: the terms file, and the postings reader that opened the
 * postings files. Opened only for a segment that holds an indexed column.
 */
public final class IndexedSegmentReader implements Closeable {

    private final IndexInput terms;
    private final PostingsReaderBase postings;

    /**
     * @param terms the terms file, positioned just past its header; the postings format reads its own header from it
     */
    public IndexedSegmentReader(SegmentReadState state, PostingsCodec codec, IndexInput terms) throws IOException {
        this.terms = terms;
        final SegmentReadState postingsState = PostingsCodec.readState(state);
        PostingsReaderBase postings = codec.newReader(postingsState);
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

    /** The reader of a column, which reads through the segment's inputs and the shared postings reader. */
    public IndexedColumnReader open(FieldInfo field, IndexedColumnMetadata metadata, StringColumnReader values, IndexInput navigation)
        throws IOException {
        return new IndexedColumnReader(metadata, values, terms, navigation, postings, PostingsCodec.fieldInfo(field.name, field.number));
    }

    public void checkIntegrity() throws IOException {
        postings.checkIntegrity();
    }

    @Override
    public void close() throws IOException {
        postings.close();
    }
}
