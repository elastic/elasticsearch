/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.store.ChecksumIndexInput;
import org.apache.lucene.store.FileTypeHint;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.IOSupplier;
import org.apache.lucene.util.IOUtils;
import org.elasticsearch.columnar.indexed.ColumnarIndexedBinaryDocValues;
import org.elasticsearch.columnar.indexed.IndexedColumnMetadata;
import org.elasticsearch.columnar.indexed.IndexedColumnReader;
import org.elasticsearch.columnar.indexed.IndexedSegmentReader;
import org.elasticsearch.columnar.indexed.PostingsCodec;
import org.elasticsearch.columnar.numeric.ColumnarNumericBinaryDocValues;
import org.elasticsearch.columnar.numeric.NumericColumnMetadata;
import org.elasticsearch.columnar.numeric.NumericColumnReader;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.MembershipFilterRegion;
import org.elasticsearch.columnar.string.StringColumnMetadata;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.columnar.substrate.ColumnInputs;
import org.elasticsearch.columnar.substrate.ColumnIterator;
import org.elasticsearch.columnar.substrate.ColumnarCodecUtil;
import org.elasticsearch.lucene.store.DocValuesDiskUsage;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Reads the columns written by {@link ColumNARDocValuesConsumer}, served at the {@code BINARY} surface
 * ({@link #getBinary}). Fields are framed generically ({@code fieldNumber}, {@link ColumnarFieldType} id,
 * string framing, metadata), so a new column type slots in by extending the read dispatch here.
 */
final class ColumNARDocValuesProducer extends DocValuesProducer implements DocValuesDiskUsage {

    private final int maxDoc;
    private final IndexInput data;
    private final IndexInput addressing;
    private final IndexInput lengths;
    private final IndexInput navigation;
    private final IndexInput skipIndex;
    private final ColumnInputs inputs;
    /** The terms file and what reads the postings, present only where the segment has an indexed column. */
    private final IndexInput terms;
    private final IndexedSegmentReader indexed;
    private final Map<Integer, Column> columns = new HashMap<>();
    private boolean closed = false;

    /**
     * A read-side column: its declared type, how a string column's blobs are framed, the metadata needed to open it, and the bytes
     * that metadata takes in the meta file.
     */
    private record Column(ColumnarFieldType type, boolean singleValued, ColumnMetadata metadata, long metadataLength) {}

    ColumNARDocValuesProducer(SegmentReadState state) throws IOException {
        this.maxDoc = state.segmentInfo.maxDoc();

        String metaName = IndexFileNames.segmentFileName(
            state.segmentInfo.name,
            state.segmentSuffix,
            ColumNARDocValuesFormat.META_EXTENSION
        );
        FormatVersion metaVersion = null;
        try (ChecksumIndexInput meta = state.directory.openChecksumInput(metaName)) {
            Throwable priorException = null;
            try {
                metaVersion = ColumnarCodecUtil.checkHeader(
                    meta,
                    ColumNARDocValuesFormat.META_CODEC,
                    state.segmentInfo.getId(),
                    state.segmentSuffix
                );
                for (int fieldNumber = meta.readInt(); fieldNumber != -1; fieldNumber = meta.readInt()) {
                    final long entryStart = meta.getFilePointer() - Integer.BYTES;
                    final Column column = readColumn(ColumnarFieldType.fromId(meta.readByte()), meta, metaVersion, entryStart);
                    // A reader of some of the fields, such as the one behind a fake postings format, holds only those.
                    if (state.fieldInfos.fieldInfo(fieldNumber) != null) {
                        columns.put(fieldNumber, column);
                    }
                }
            } catch (Throwable e) {
                priorException = e;
            } finally {
                CodecUtil.checkFooter(meta, priorException);
            }
        }

        boolean success = false;
        try {
            data = openInput(state, state.context, ColumNARDocValuesFormat.DATA_EXTENSION, ColumNARDocValuesFormat.DATA_CODEC, metaVersion);
            addressing = openInput(
                state,
                state.context,
                ColumNARDocValuesFormat.ADDRESSING_EXTENSION,
                ColumNARDocValuesFormat.ADDRESSING_CODEC,
                metaVersion
            );
            lengths = openInput(
                state,
                state.context,
                ColumNARDocValuesFormat.LENGTHS_EXTENSION,
                ColumNARDocValuesFormat.LENGTHS_CODEC,
                metaVersion
            );
            // Index-like: every read consults the navigation, and the skip index decides what to read.
            navigation = openInput(
                state,
                state.context.withHints(FileTypeHint.INDEX),
                ColumNARDocValuesFormat.NAVIGATION_EXTENSION,
                ColumNARDocValuesFormat.NAVIGATION_CODEC,
                metaVersion
            );
            skipIndex = openInput(
                state,
                state.context.withHints(FileTypeHint.INDEX),
                ColumNARDocValuesFormat.SKIP_EXTENSION,
                ColumNARDocValuesFormat.SKIP_CODEC,
                metaVersion
            );
            inputs = new ColumnInputs(data, addressing, lengths, navigation);
            final PostingsCodec postingsCodec = postingsCodecOf(columns, state.segmentInfo.name);
            if (postingsCodec == null) {
                terms = null;
                indexed = null;
            } else {
                terms = openInput(
                    state,
                    state.context.withHints(FileTypeHint.INDEX),
                    ColumNARDocValuesFormat.TERMS_EXTENSION,
                    ColumNARDocValuesFormat.TERMS_CODEC,
                    metaVersion
                );
                indexed = new IndexedSegmentReader(state, postingsCodec, terms);
            }
            success = true;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(this);
            }
        }
    }

    /**
     * The postings format the segment's indexed columns were written with, or null if it holds none. They share one postings
     * writer, so they agree.
     */
    private static PostingsCodec postingsCodecOf(Map<Integer, Column> columns, String segment) throws IOException {
        PostingsCodec codec = null;
        for (Column column : columns.values()) {
            if (column.metadata() instanceof IndexedColumnMetadata indexed) {
                final PostingsCodec own = PostingsCodec.fromId(indexed.postingsCodec());
                if (codec != null && codec != own) {
                    throw new CorruptIndexException("segment [" + segment + "] has indexed columns of different postings formats", segment);
                }
                codec = own;
            }
        }
        return codec;
    }

    /** Opens one of the segment's files, checking its header against the metadata's format version. */
    private static IndexInput openInput(SegmentReadState state, IOContext context, String extension, String codec, FormatVersion expected)
        throws IOException {
        final String name = IndexFileNames.segmentFileName(state.segmentInfo.name, state.segmentSuffix, extension);
        final IndexInput in = state.directory.openInput(name, context);
        boolean success = false;
        try {
            final FormatVersion version = ColumnarCodecUtil.checkHeader(in, codec, state.segmentInfo.getId(), state.segmentSuffix);
            if (expected.equals(version) == false) {
                throw new CorruptIndexException(
                    "Format versions mismatch: meta=" + expected.version() + ", " + extension + "=" + version.version(),
                    in
                );
            }
            // Retrieving the checksum reads the footer, so the input is put back where the header ended: the terms
            // file holds the postings format's own header next, which it reads from there.
            final long headerEnd = in.getFilePointer();
            CodecUtil.retrieveChecksum(in);
            in.seek(headerEnd);
            success = true;
            return in;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(in);
            }
        }
    }

    private Column readColumn(ColumnarFieldType type, ChecksumIndexInput meta, final FormatVersion formatVersion, long entryStart)
        throws IOException {
        return switch (type) {
            case LONG, DOUBLE -> {
                final NumericColumnMetadata numeric = NumericColumnMetadata.readFrom(meta, maxDoc, formatVersion);
                yield new Column(type, false, numeric, meta.getFilePointer() - entryStart);
            }
            case STRING -> {
                final boolean singleValued = readSingleValued(meta);
                final StringColumnMetadata string = StringColumnMetadata.readFrom(meta, maxDoc, formatVersion);
                yield new Column(type, singleValued, string, meta.getFilePointer() - entryStart);
            }
            case INDEXED -> {
                final boolean singleValued = readSingleValued(meta);
                final IndexedColumnMetadata column = IndexedColumnMetadata.readFrom(meta, maxDoc, formatVersion);
                yield new Column(type, singleValued, column, meta.getFilePointer() - entryStart);
            }
        };
    }

    private static boolean readSingleValued(ChecksumIndexInput meta) throws IOException {
        final byte framing = meta.readByte();
        return switch (framing) {
            case ColumNARDocValuesFormat.COLUMNAR_PAYLOAD -> false;
            case ColumNARDocValuesFormat.PLAIN -> true;
            default -> throw new CorruptIndexException("unknown string column framing [" + framing + "]", meta);
        };
    }

    @Override
    public BinaryDocValues getBinary(FieldInfo field) throws IOException {
        Column column = columns.get(field.number);
        if (column == null) {
            throw new IllegalStateException("field [" + field.name + "] is not a ColumNAR column");
        }
        // The metadata a column carries follows from its type, so the two always agree; the sealed
        // interface is what lets a second column type arrive without another shape here.
        return switch (column.metadata()) {
            case NumericColumnMetadata numeric -> numericBinary(numeric);
            case StringColumnMetadata string -> stringBinary(string, column.singleValued());
            case IndexedColumnMetadata indexedColumn -> indexedBinary(field, indexedColumn, column.singleValued());
        };
    }

    private BinaryDocValues indexedBinary(FieldInfo field, IndexedColumnMetadata metadata, boolean singleValued) throws IOException {
        final StringColumnReader reader = StringColumnReader.open(metadata.values(), inputs, skipIndex);
        final IndexedColumnReader index = indexed.open(field, metadata, reader, navigation);
        final IOSupplier<StringColumnReader> prefetchColumn = metadata.values().numDocsWithField() == 0
            ? null
            : () -> StringColumnReader.open(metadata.values(), inputs.cloneInputs(), skipIndex);
        return new ColumnarIndexedBinaryDocValues(reader, reader.iterator(), singleValued, prefetchColumn, index);
    }

    private BinaryDocValues stringBinary(StringColumnMetadata metadata, boolean singleValued) throws IOException {
        StringColumnReader reader = StringColumnReader.open(metadata, inputs, skipIndex);
        // A column with no value has nothing to prefetch.
        IOSupplier<StringColumnReader> prefetchColumn = metadata.numDocsWithField() == 0
            ? null
            : () -> StringColumnReader.open(metadata, inputs.cloneInputs(), skipIndex);
        return new ColumnarStringBinaryDocValues(reader, reader.iterator(), singleValued, prefetchColumn);
    }

    private BinaryDocValues numericBinary(NumericColumnMetadata metadata) throws IOException {
        NumericColumnReader reader = new NumericColumnReader(metadata, inputs);
        ColumnIterator iterator = reader.iterator();
        IOSupplier<NumericColumnReader> prefetchColumn = metadata.numDocsWithField() == 0
            ? null
            : () -> new NumericColumnReader(metadata, inputs.cloneInputs());
        return new ColumnarNumericBinaryDocValues(reader, iterator, maxDoc, metadata.skipper(), skipIndex, prefetchColumn);
    }

    @Override
    public NumericDocValues getNumeric(FieldInfo field) {
        throw typedNotSupported("numeric");
    }

    @Override
    public SortedNumericDocValues getSortedNumeric(FieldInfo field) {
        throw typedNotSupported("sorted-numeric");
    }

    @Override
    public SortedDocValues getSorted(FieldInfo field) {
        throw typedNotSupported("sorted");
    }

    @Override
    public SortedSetDocValues getSortedSet(FieldInfo field) {
        throw typedNotSupported("sorted-set");
    }

    @Override
    public boolean visitDiskUsage(FieldInfo field, Visitor visitor) {
        final Column column = columns.get(field.number);
        if (column == null || column.metadata().visitDiskUsage(visitor) == false) {
            return false;
        }
        visitor.docValuesMetadata(column.metadataLength());
        return true;
    }

    @Override
    public DocValuesSkipper getSkipper(FieldInfo field) {
        // Deliberately unsupported: a ColumNAR column is exposed as a BINARY field, and a BINARY field
        // cannot carry a Lucene skip index, so Lucene never calls this. Range pushdown does not rely on
        // a Lucene skipper — it uses the column's own skip index, driven by ColumnarNumericRangeQuery
        // through the binary reader.
        throw typedNotSupported("skipper");
    }

    private static UnsupportedOperationException typedNotSupported(String shape) {
        return new UnsupportedOperationException(
            "ColumNAR is a binary doc-values format and does not serve " + shape + " doc values; read the column at getBinary"
        );
    }

    @Override
    public long bloomFilterBytes(FieldInfo field) throws IOException {
        final Column column = columns.get(field.number);
        if (column == null) {
            return 0L;
        }
        return switch (column.metadata()) {
            case StringColumnMetadata string -> MembershipFilterRegion.bytes(string);
            case IndexedColumnMetadata indexedColumn -> MembershipFilterRegion.bytes(indexedColumn.values());
            case NumericColumnMetadata numeric -> 0L;
        };
    }

    @Override
    public void checkIntegrity() throws IOException {
        CodecUtil.checksumEntireFile(data);
        CodecUtil.checksumEntireFile(addressing);
        CodecUtil.checksumEntireFile(lengths);
        CodecUtil.checksumEntireFile(navigation);
        CodecUtil.checksumEntireFile(skipIndex);
        if (indexed != null) {
            CodecUtil.checksumEntireFile(terms);
            indexed.checkIntegrity();
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        IOUtils.close(data, addressing, lengths, navigation, skipIndex, indexed, terms);
    }
}
