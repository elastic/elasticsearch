/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.LongBlocks;
import org.elasticsearch.columnar.substrate.DiskSpans;
import org.elasticsearch.columnar.substrate.MonotonicWriter;

import java.io.IOException;

/**
 * Where each document's slots begin, held as a count a document and a base a block.
 *
 * <p>A document's first slot is every count before it added up. Counts are what is kept because they stay
 * small, bounded by what one document holds, and on a column whose documents mostly hold the same number
 * they are the same value over and over, which the stages the counts run take out.
 *
 * <p>A base is the address its block of counts starts at, so reaching a document costs the counts in that
 * block and nothing for the column before it.
 *
 * @param counts       how many slots each document holds, one value a document, in rank order
 * @param bases        the first slot address of every block of {@code counts}
 * @param someDocumentHoldsSeveral whether a document holds more than one slot, which the counts alone answer
 *                                 only by being read; a column keeps addressing for a document holding none
 *                                 just as much
 */
public record SlotAddressing(LongBlocks.Metadata counts, MonotonicWriter.Table bases, boolean someDocumentHoldsSeveral) {

    /** What a column whose slots are in step with its documents holds: a rank is its own value address. */
    public static final SlotAddressing NONE = new SlotAddressing(null, MonotonicWriter.Table.NONE, false);

    /** How many blocks of counts a column of {@code numDocsWithField} documents has. */
    static long numBlocks(int numDocsWithField, int blockSize) {
        return (numDocsWithField + blockSize - 1L) / blockSize;
    }

    /** Adds the addressing to {@code spans}: the counts of each document's slots, and the table of where its slots begin. */
    void addSpans(DiskSpans spans) {
        if (counts == null) {
            return;
        }
        counts.addSpans(spans, DiskSpans.File.ADDRESSING);
        spans.add(DiskSpans.File.NAVIGATION, bases);
    }

    void writeTo(DataOutput out, FormatVersion formatVersion) throws IOException {
        out.writeByte((byte) (someDocumentHoldsSeveral ? 1 : 0));
        counts.writeTo(out, formatVersion);
        out.writeVLong(bases.dataOffset());
        out.writeVLong(bases.dataLength());
        out.writeVInt(bases.meta().length);
        out.writeBytes(bases.meta(), 0, bases.meta().length);
    }

    static SlotAddressing readFrom(DataInput in, FormatVersion formatVersion) throws IOException {
        final boolean someDocumentHoldsSeveral = in.readByte() != 0;
        final LongBlocks.Metadata counts = LongBlocks.Metadata.readFrom(in, formatVersion);
        final long dataOffset = in.readVLong();
        final long dataLength = in.readVLong();
        final byte[] meta = new byte[in.readVInt()];
        in.readBytes(meta, 0, meta.length);
        return new SlotAddressing(counts, new MonotonicWriter.Table(dataOffset, dataLength, meta), someDocumentHoldsSeveral);
    }
}
