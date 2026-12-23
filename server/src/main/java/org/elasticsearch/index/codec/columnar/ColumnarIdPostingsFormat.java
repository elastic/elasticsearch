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
import org.apache.lucene.codecs.perfield.PerFieldPostingsFormat;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.Fields;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.mapper.IdFieldMapper;

import java.io.IOException;

/**
 * The postings of {@code _id} in an index that keeps ids only in an indexed column of its doc values. Nothing is written for the
 * field: it is indexed with an empty token stream, and this format reads its terms from the column, through the doc values
 * producer of the segment.
 */
public class ColumnarIdPostingsFormat extends PostingsFormat {

    public static final String FORMAT_NAME = "ColumnarId";
    public static final String SUFFIX = "0";

    public ColumnarIdPostingsFormat() {
        super(FORMAT_NAME);
    }

    /** Whether the segment reads the terms of this field through this format. */
    public static boolean isColumnarId(FieldInfo fieldInfo) {
        return IdFieldMapper.NAME.equals(fieldInfo.getName())
            && FORMAT_NAME.equals(fieldInfo.getAttribute(PerFieldPostingsFormat.PER_FIELD_FORMAT_KEY));
    }

    @Override
    public FieldsProducer fieldsProducer(SegmentReadState state) throws IOException {
        DocValuesProducer docValuesProducer = null;
        boolean success = false;
        try {
            final FieldInfo idInfo = state.fieldInfos.fieldInfo(IdFieldMapper.NAME);
            // Only _id: the doc values format then opens its column alone, and the segment suffix is erased, as it is the one
            // of the postings and the doc values format of the codec finds its own.
            final SegmentReadState docValuesState = new SegmentReadState(
                state.directory,
                state.segmentInfo,
                new FieldInfos(new FieldInfo[] { idInfo }),
                state.context,
                ""
            );
            docValuesProducer = state.segmentInfo.getCodec().docValuesFormat().fieldsProducer(docValuesState);
            final FieldsProducer producer = new ColumnarIdFieldsProducer(idInfo, docValuesProducer);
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
                // the producers, which has nothing to write either: the doc values format merges the column and its index.
                if (state.context.flushInfo() != null) {
                    for (String field : fields) {
                        if (IdFieldMapper.NAME.equals(field)) {
                            final String message = "Field [" + IdFieldMapper.NAME + "] has terms produced during indexing";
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
