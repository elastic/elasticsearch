/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.indexed;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;
import org.elasticsearch.columnar.ColumnMetadata;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.string.StringColumnMetadata;
import org.elasticsearch.columnar.substrate.DiskSpans;
import org.elasticsearch.columnar.substrate.MonotonicWriter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Describes an indexed column: a string column whose values are ordinals into a dictionary that holds every term, plus
 * what turns an ordinal into the term's postings. The dictionary is the string column's own, so {@link #values()} is read
 * as any dictionary column is; this adds the term states, which say where each term's postings are in the files of
 * the postings format, and where in those files this column's postings lie.
 *
 * @param values           the column's values, a dictionary column without escapes, or an empty column when no document
 *                         holds a value
 * @param postingsCodec    the {@link PostingsCodec#id() id} of the format the postings are written in
 * @param numTerms         the terms in the dictionary, the ordinals of which, less the reserved ones, name the term states
 * @param sumDocFreq       the documents each term is in, summed over the terms
 * @param termStatesOffset where the term states begin in the terms file
 * @param termStatesLength how many bytes they occupy
 * @param termStateBlock   the terms to a block of states, each block being decoded from its start
 * @param termStateBlocks  where each block of states begins in the terms file
 * @param postings         the ranges of the postings files this column's doc lists occupy
 */
public record IndexedColumnMetadata(
    StringColumnMetadata values,
    byte postingsCodec,
    int numTerms,
    long sumDocFreq,
    long termStatesOffset,
    long termStatesLength,
    int termStateBlock,
    MonotonicWriter.Table termStateBlocks,
    List<PostingsRange> postings
) implements ColumnMetadata {

    /** The bytes {@code [start, end)} of the postings file with extension {@code extension}. */
    public record PostingsRange(String extension, long start, long end) {}

    /** A column in which no document holds a value. */
    public static IndexedColumnMetadata empty(StringColumnMetadata values) {
        return new IndexedColumnMetadata(values, PostingsCodec.CURRENT.id(), 0, 0, 0, 0, 0, MonotonicWriter.Table.NONE, List.of());
    }

    @Override
    public void writeTo(DataOutput out, FormatVersion formatVersion) throws IOException {
        values.writeTo(out, formatVersion);
        out.writeVInt(numTerms);
        if (numTerms == 0) {
            return;
        }
        out.writeByte(postingsCodec);
        out.writeVLong(sumDocFreq);
        out.writeVLong(termStatesOffset);
        out.writeVLong(termStatesLength);
        out.writeVInt(termStateBlock);
        out.writeVLong(termStateBlocks.dataOffset());
        out.writeVLong(termStateBlocks.dataLength());
        out.writeVInt(termStateBlocks.meta().length);
        out.writeBytes(termStateBlocks.meta(), 0, termStateBlocks.meta().length);
        out.writeVInt(postings.size());
        for (PostingsRange range : postings) {
            out.writeString(range.extension());
            out.writeVLong(range.start());
            out.writeVLong(range.end() - range.start());
        }
    }

    public static IndexedColumnMetadata readFrom(DataInput in, int maxDoc, FormatVersion formatVersion) throws IOException {
        final StringColumnMetadata values = StringColumnMetadata.readFrom(in, maxDoc, formatVersion);
        final int numTerms = in.readVInt();
        if (numTerms == 0) {
            if (values.numDocsWithField() != 0) {
                throw new CorruptIndexException("an indexed column with [" + values.numDocsWithField() + "] documents has no terms", in);
            }
            return empty(values);
        }
        if (values instanceof StringColumnMetadata.Dictionary dictionary) {
            if (dictionary.dictionarySize() != numTerms || dictionary.hasEscapes() || dictionary.hasNullSlots()) {
                throw new CorruptIndexException(
                    "an indexed column has [" + numTerms + "] terms but a dictionary of [" + dictionary.dictionarySize() + "]",
                    in
                );
            }
        } else {
            throw new CorruptIndexException("an indexed column with terms has the layout [" + values.layout() + "]", in);
        }
        final byte postingsCodec = in.readByte();
        try {
            PostingsCodec.fromId(postingsCodec);
        } catch (IllegalArgumentException e) {
            throw new CorruptIndexException(e.getMessage(), in, e);
        }
        final long sumDocFreq = in.readVLong();
        final long termStatesOffset = in.readVLong();
        final long termStatesLength = in.readVLong();
        final int termStateBlock = in.readVInt();
        if (termStateBlock < 1) {
            throw new CorruptIndexException("invalid term state block [" + termStateBlock + "]", in);
        }
        final long tableOffset = in.readVLong();
        final long tableLength = in.readVLong();
        final byte[] tableMeta = new byte[in.readVInt()];
        in.readBytes(tableMeta, 0, tableMeta.length);
        final int ranges = in.readVInt();
        final List<PostingsRange> postings = new ArrayList<>(ranges);
        for (int i = 0; i < ranges; i++) {
            final String extension = in.readString();
            final long start = in.readVLong();
            postings.add(new PostingsRange(extension, start, start + in.readVLong()));
        }
        return new IndexedColumnMetadata(
            values,
            postingsCodec,
            numTerms,
            sumDocFreq,
            termStatesOffset,
            termStatesLength,
            termStateBlock,
            new MonotonicWriter.Table(tableOffset, tableLength, tableMeta),
            List.copyOf(postings)
        );
    }

    @Override
    public void addSpans(DiskSpans spans) {
        values.addSpans(spans);
        if (numTerms == 0) {
            return;
        }
        spans.add(DiskSpans.File.TERMS, termStatesOffset, termStatesLength);
        spans.add(DiskSpans.File.NAVIGATION, termStateBlocks);
        for (PostingsRange range : postings) {
            spans.add(DiskSpans.File.POSTINGS, range.start(), range.end() - range.start());
        }
    }
}
