/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.indexed;

import org.apache.lucene.codecs.BlockTermState;
import org.apache.lucene.codecs.PostingsReaderBase;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.LongValues;
import org.elasticsearch.columnar.substrate.MonotonicReader;
import org.elasticsearch.columnar.substrate.internal.ByteArrayInts;

import java.io.IOException;

/**
 * Reads the term states {@link TermStateWriter} wrote. A block of singletons is read at any term of it; any other is
 * decoded forward from its start, and the last state decoded is kept, so asking for the terms of a block in order decodes
 * each state once.
 *
 * <p>Not thread safe: it reads through an input of its own, and answers with one state that the next call overwrites.
 */
final class TermStateReader {

    private final IndexInput terms;
    private final LongValues blockStarts;
    private final int numTerms;
    private final PostingsReaderBase postings;
    private final FieldInfo fieldInfo;
    private final BlockTermState state;
    private final int[] docs = new int[TermStateWriter.BLOCK];
    private final int[] steps = new int[TermStateWriter.BLOCK];
    private byte[] scratch = new byte[0];
    /** The block {@link #state} is read from, or -1 before the first read. */
    private int block = -1;
    /** Whether {@link #block} holds only terms of one document, whose documents are then in {@link #docs}. */
    private boolean singletons;
    /** The ordinal {@link #state} holds, or -1 when none of the block's has been decoded. */
    private int decoded = -1;
    private boolean absolute;

    TermStateReader(
        IndexInput terms,
        IndexedColumnMetadata metadata,
        IndexInput navigation,
        PostingsReaderBase postings,
        FieldInfo fieldInfo
    ) throws IOException {
        this.terms = terms.clone();
        this.numTerms = metadata.numTerms();
        this.postings = postings;
        this.fieldInfo = fieldInfo;
        this.state = postings.newTermState();
        this.blockStarts = MonotonicReader.open(
            navigation,
            metadata.termStateBlocks().meta(),
            (numTerms + TermStateWriter.BLOCK - 1L) / TermStateWriter.BLOCK,
            metadata.termStateBlocks().dataOffset(),
            metadata.termStateBlocks().dataLength()
        );
    }

    /** The state of term {@code ord}, valid until the next call. */
    BlockTermState state(int ord) throws IOException {
        if (ord < 0 || ord >= numTerms) {
            throw new IllegalArgumentException("term [" + ord + "] is not in [0, " + numTerms + ")");
        }
        if (ord == decoded) {
            return state;
        }
        final int wanted = ord / TermStateWriter.BLOCK;
        if (wanted != block || (singletons == false && ord < decoded)) {
            startBlock(wanted);
        }
        if (singletons) {
            PostingsCodec.setSingleton(state, docs[ord % TermStateWriter.BLOCK]);
            decoded = ord;
            return state;
        }
        while (decoded < ord) {
            decoded++;
            final int docFreq = terms.readVInt();
            if (docFreq == 1) {
                PostingsCodec.setSingleton(state, terms.readVInt());
            } else {
                state.docFreq = docFreq;
                // Only docs are indexed, so every document holds the term once.
                state.totalTermFreq = docFreq;
                postings.decodeTerm(terms, fieldInfo, state, absolute);
                absolute = false;
            }
        }
        return state;
    }

    private void startBlock(int wanted) throws IOException {
        terms.seek(blockStarts.get(wanted));
        block = wanted;
        decoded = wanted * TermStateWriter.BLOCK - 1;
        absolute = true;
        final int marker = terms.readByte() & 0xFF;
        singletons = marker != TermStateWriter.GENERAL;
        if (singletons) {
            final int count = Math.min(TermStateWriter.BLOCK, numTerms - wanted * TermStateWriter.BLOCK);
            if (marker >= TermStateWriter.DELTA) {
                final int bits = marker - TermStateWriter.DELTA;
                final int first = terms.readVInt();
                final long least = terms.readZLong();
                final int length = ByteArrayInts.bitPackedLength(count - 1, bits);
                scratch = ArrayUtil.growNoCopy(scratch, length);
                terms.readBytes(scratch, 0, length);
                ByteArrayInts.readBitPacked(scratch, 0, count - 1, bits, steps);
                docs[0] = first;
                for (int i = 1; i < count; i++) {
                    docs[i] = (int) (docs[i - 1] + least + steps[i - 1]);
                }
            } else {
                final int bits = marker - TermStateWriter.ABSOLUTE;
                final int length = ByteArrayInts.bitPackedLength(count, bits);
                scratch = ArrayUtil.growNoCopy(scratch, length);
                terms.readBytes(scratch, 0, length);
                ByteArrayInts.readBitPacked(scratch, 0, count, bits, docs);
            }
        }
    }
}
