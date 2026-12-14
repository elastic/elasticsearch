/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.postings;

import org.apache.lucene.codecs.FieldsConsumer;
import org.apache.lucene.codecs.FieldsProducer;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;

import java.io.IOException;

/// A postings format for the `_id` field that writes and reads exactly like its delegate, under a name of its own.
///
/// Files are named after the postings format that wrote them (e.g., `_3_Lucene104_0.tim`), and a segment writes that
/// name and not that of the class. While reading the segments, we resolve the name back to a class with SPI ([PostingsFormat#forName]).
/// So the only way to get the `_id` fields into files of their own, with a name that tells them apart from the files of other fields
/// is to write them with a format registered under a name of its own.
public abstract class IdPostingsFormat extends PostingsFormat {
    private final PostingsFormat delegate;

    protected IdPostingsFormat(String name, PostingsFormat delegate) {
        super(name);
        this.delegate = delegate;
    }

    @Override
    public FieldsConsumer fieldsConsumer(SegmentWriteState state) throws IOException {
        return delegate.fieldsConsumer(state);
    }

    @Override
    public FieldsProducer fieldsProducer(SegmentReadState state) throws IOException {
        return delegate.fieldsProducer(state);
    }

    @Override
    public String toString() {
        return getName() + "(delegate=" + delegate + ")";
    }

    public static boolean isIdPostingsFile(String fileName) {
        final var parts = IndexFileNames.stripExtension(fileName).split("_");
        if (parts.length < 3) {
            return false;
        }
        final var formatName = parts[parts.length - 2];
        return PostingsFormat.availablePostingsFormats().contains(formatName)
            && PostingsFormat.forName(formatName) instanceof IdPostingsFormat;
    }
}
