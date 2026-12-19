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
import org.apache.lucene.codecs.FieldsConsumer;
import org.apache.lucene.codecs.FieldsProducer;
import org.apache.lucene.codecs.NormsProducer;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.index.Fields;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.mapper.IdFieldMapper;

import java.io.IOException;

/**
 * Postings of the {@code _id} field of a strict columnar index, which has no inverted index: the terms are answered from the
 * Bloom filters of the {@code _id} doc values column. See {@link ColumnarIdFieldsProducer}.
 */
public class ColumnarIdPostingsFormat extends PostingsFormat {

    public static final String FORMAT_NAME = "ColumnarId";
    public static final String SUFFIX = "0";

    public ColumnarIdPostingsFormat() {
        super(FORMAT_NAME);
    }

    @Override
    public FieldsProducer fieldsProducer(SegmentReadState state) throws IOException {
        DocValuesProducer docValuesProducer = null;
        boolean success = false;
        try {
            // Erase the segment suffix (used only for reading postings)
            final SegmentReadState docValuesState = new SegmentReadState(state, "");
            docValuesProducer = state.segmentInfo.getCodec().docValuesFormat().fieldsProducer(docValuesState);
            final FieldsProducer producer = new ColumnarIdFieldsProducer(state.fieldInfos, docValuesProducer);
            success = true;
            return producer;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(docValuesProducer);
            }
        }
    }

    @Override
    public FieldsConsumer fieldsConsumer(SegmentWriteState state) {
        return new FieldsConsumer() {
            @Override
            public void write(Fields fields, NormsProducer norms) {
                // The field is indexed with empty token streams, so a flush never hands it over. A merge hands over the merged view of
                // the producers, which has nothing to write either: the doc values are merged by their own format.
                if (state.context.flushInfo() != null) {
                    for (var field : fields) {
                        if (IdFieldMapper.NAME.equals(field)) {
                            var message = "Field [" + IdFieldMapper.NAME + "] has terms produced during indexing";
                            assert false : message;
                            throw new IllegalArgumentException(message);
                        }
                    }
                }
            }

            @Override
            public void close() {}
        };
    }
}
