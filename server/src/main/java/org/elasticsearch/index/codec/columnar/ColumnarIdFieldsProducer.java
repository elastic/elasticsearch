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
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.indexed.IndexedColumnReader;
import org.elasticsearch.columnar.indexed.IndexedColumnSource;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.mapper.IdFieldMapper;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;

/**
 * The terms of {@code _id} are those of the indexed column the doc values producer serves, in term order, so every kind of seek
 * works. The index reader of a column is not thread safe, so each terms enum opens its own.
 */
final class ColumnarIdFieldsProducer extends FieldsProducer {

    private static final List<String> FIELD_NAMES = List.of(IdFieldMapper.NAME);

    private final FieldInfo idInfo;
    private final DocValuesProducer docValuesProducer;
    private volatile Stats stats;

    ColumnarIdFieldsProducer(FieldInfo idInfo, DocValuesProducer docValuesProducer) {
        this.idInfo = idInfo;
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
        return new IdTerms();
    }

    @Override
    public void checkIntegrity() throws IOException {
        docValuesProducer.checkIntegrity();
    }

    @Override
    public void close() throws IOException {
        IOUtils.close(docValuesProducer);
    }

    private IndexedColumnReader openIndex() throws IOException {
        final BinaryDocValues values = docValuesProducer.getBinary(idInfo);
        if (values instanceof IndexedColumnSource source) {
            return source.indexed();
        }
        throw new IllegalStateException(
            "_id doc values of a segment read by [" + ColumnarIdPostingsFormat.FORMAT_NAME + "] are [" + values + "]"
        );
    }

    private Stats stats() throws IOException {
        Stats current = stats;
        if (current == null) {
            final IndexedColumnReader index = openIndex();
            current = new Stats(index.numTerms(), index.docCount(), index.sumDocFreq());
            stats = current;
        }
        return current;
    }

    private record Stats(long numTerms, int docCount, long sumDocFreq) {}

    private final class IdTerms extends Terms {

        @Override
        public TermsEnum iterator() throws IOException {
            return new ColumnarIdTermsEnum(openIndex());
        }

        @Override
        public long size() throws IOException {
            return stats().numTerms();
        }

        @Override
        public long getSumTotalTermFreq() throws IOException {
            return stats().sumDocFreq();
        }

        @Override
        public long getSumDocFreq() throws IOException {
            return stats().sumDocFreq();
        }

        @Override
        public int getDocCount() throws IOException {
            return stats().docCount();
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

        @Override
        public BytesRef getMin() throws IOException {
            final IndexedColumnReader index = openIndex();
            return index.numTerms() == 0 ? null : BytesRef.deepCopyOf(index.term(0, new BytesRef()));
        }

        @Override
        public BytesRef getMax() throws IOException {
            final IndexedColumnReader index = openIndex();
            return index.numTerms() == 0 ? null : BytesRef.deepCopyOf(index.term(index.numTerms() - 1, new BytesRef()));
        }
    }
}
