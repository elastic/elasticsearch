/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.blockloader.docvalues.fn;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.mapper.BinaryDocValuesFormat;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BlockDocValuesReader;
import org.elasticsearch.index.mapper.blockloader.docvalues.MultiValueColumnarPayloadBinaryDocValuesReader;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.SortedDvSingletonOrSet;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingSortedSetDocValues;

import java.io.IOException;

/**
 * Loads whether each document has a value for a {@code BytesRef} field, without reading the value. Backs
 * {@code field IS NOT NULL} once it is pushed into the field load, for a query that checks a field for nulls
 * but never reads it: a CASE over several {@code IS NOT NULL} checks, say. Positioning the doc values on a
 * document is all it does for most formats, so no ordinal, term or value is looked up.
 * <p>
 * It answers {@code true} exactly where the value loader of the same doc values loads a non-null value.
 * Values the field does not keep in doc values, like those above {@code ignore_above}, are null there too.
 * </p>
 */
public class PresenceFromBytesRefDocValuesBlockLoader extends BlockDocValuesReader.DocValuesBlockLoader {
    private final String fieldName;
    private final ByteSizeValue ordinalsByteSize;
    @Nullable
    private final BinaryDocValuesFormat binaryFormat;

    /**
     * @param ordinalsByteSize the size of the ordinals, for sorted or sorted-set doc values
     * @param binaryFormat the framing of binary doc values, or {@code null} for sorted or sorted-set doc values
     */
    public PresenceFromBytesRefDocValuesBlockLoader(
        String fieldName,
        ByteSizeValue ordinalsByteSize,
        @Nullable BinaryDocValuesFormat binaryFormat
    ) {
        this.fieldName = fieldName;
        this.ordinalsByteSize = ordinalsByteSize;
        this.binaryFormat = binaryFormat;
    }

    @Override
    public BlockLoader.BooleanBuilder builder(BlockLoader.BlockFactory factory, int expectedCount) {
        return factory.booleans(expectedCount);
    }

    @Override
    public ColumnAtATimeReader reader(CircuitBreaker breaker, LeafReaderContext context) throws IOException {
        if (binaryFormat == null) {
            SortedDvSingletonOrSet dv = SortedDvSingletonOrSet.get(breaker, ordinalsByteSize, context, fieldName);
            // A sorted-set view of single-valued doc values positions the same way, so one reader covers both.
            return dv == null ? new Absent() : new FromOrds(dv.forceSet());
        }
        TrackingBinaryDocValues binary = TrackingBinaryDocValues.get(breaker, context, fieldName);
        if (binary == null) {
            return new Absent();
        }
        return switch (binaryFormat) {
            // The payload carries its slots, nulls included, so a document can hold a payload of nulls only.
            case COLUMNAR_PAYLOAD -> new FromColumnarPayload(binary);
            // A document without a non-null value writes no blob, at most a count in the .counts companion.
            case PLAIN, SEPARATE_COUNT, ARRAY_ORDER_INLINE_NULL -> new FromBinary(binary);
        };
    }

    @Override
    public String toString() {
        return "PresenceFromBytesRefDocValues[" + fieldName + "]";
    }

    /** Reads one {@code boolean} per document. */
    private abstract static class PresenceReader extends BlockDocValuesReader {
        PresenceReader() {
            super(null);
        }

        @Override
        public final BlockLoader.Block read(BlockLoader.BlockFactory factory, BlockLoader.Docs docs, int offset, boolean nullsFiltered)
            throws IOException {
            try (BlockLoader.BooleanBuilder builder = factory.booleans(docs.count() - offset)) {
                for (int i = offset; i < docs.count(); i++) {
                    builder.appendBoolean(present(docs.get(i)));
                }
                return builder.build();
            }
        }

        abstract boolean present(int doc) throws IOException;
    }

    private static final class FromOrds extends PresenceReader {
        private final TrackingSortedSetDocValues docValues;

        FromOrds(TrackingSortedSetDocValues docValues) {
            this.docValues = docValues;
        }

        @Override
        boolean present(int doc) throws IOException {
            return docValues.docValues().advanceExact(doc);
        }

        @Override
        protected int docId() {
            return docValues.docValues().docID();
        }

        @Override
        public String toString() {
            return "PresenceFromBytesRefDocValues.Ords";
        }

        @Override
        public void close() {
            docValues.close();
        }
    }

    private static class FromBinary extends PresenceReader implements Releasable {
        protected final TrackingBinaryDocValues docValues;

        FromBinary(TrackingBinaryDocValues docValues) {
            this.docValues = docValues;
        }

        @Override
        boolean present(int doc) throws IOException {
            return docValues.docValues().advanceExact(doc);
        }

        @Override
        protected int docId() {
            return docValues.docValues().docID();
        }

        @Override
        public String toString() {
            return "PresenceFromBytesRefDocValues.Binary";
        }

        @Override
        public void close() {
            docValues.close();
        }
    }

    private static final class FromColumnarPayload extends FromBinary {
        private final MultiValueColumnarPayloadBinaryDocValuesReader payload = new MultiValueColumnarPayloadBinaryDocValuesReader();

        FromColumnarPayload(TrackingBinaryDocValues docValues) {
            super(docValues);
        }

        @Override
        boolean present(int doc) throws IOException {
            return docValues.docValues().advanceExact(doc) && payload.hasNonNull(docValues.docValues().binaryValue());
        }

        @Override
        public String toString() {
            return "PresenceFromBytesRefDocValues.ColumnarPayload";
        }
    }

    /** A segment without any value for the field: every document is absent. */
    private static final class Absent extends PresenceReader {
        @Override
        boolean present(int doc) {
            return false;
        }

        @Override
        protected int docId() {
            return -1;
        }

        @Override
        public String toString() {
            return "PresenceFromBytesRefDocValues.Absent";
        }

        @Override
        public void close() {}
    }
}
