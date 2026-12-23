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
import org.apache.lucene.codecs.PushPostingsWriterBase;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.columnar.substrate.MonotonicWriter;
import org.elasticsearch.columnar.substrate.internal.ByteArrayInts;

import java.io.IOException;
import java.util.Arrays;

/**
 * Writes the term states of one column into the terms file, a block of {@link #BLOCK} of them at a time; where each block
 * starts is a table in the navigation file.
 *
 * <p>A block whose terms each have one document is one of two forms, whichever is smaller. {@link #ABSOLUTE} is
 * {@code [ABSOLUTE + bits]} then the documents bit-packed at {@code bits} each, so a term costs the width of a document
 * number. {@link #DELTA} is {@code [DELTA + bits]}, the first document as a vInt, the least step from one document to the
 * next as a zig-zag vLong, and then each step less that, bit-packed; it is the one that pays where neighbouring terms are
 * in neighbouring documents, as when the index is sorted by what the ids follow. Any other block is {@code [0]} then, for each term, its
 * document frequency and either its document, for a term with one, or what the postings format encodes, as a delta from the
 * last term it encoded for, so that block is decoded from its start.
 */
final class TermStateWriter {

    /** Terms to a block: a read decodes at most this many states to reach one. */
    static final int BLOCK = 64;

    /** The first byte of a block that is not all singletons. */
    static final int GENERAL = 0;

    /** What the first byte of a block of singletons is, less the bits per document, for each of its two forms. */
    static final int ABSOLUTE = 1;
    static final int DELTA = 33;

    /** The most bits a packed value takes, which is what {@link ByteArrayInts} packs through an {@code int}. */
    private static final int MAX_PACKED_BITS = 31;

    private final IndexOutput terms;
    private final PushPostingsWriterBase postings;
    private final FieldInfo fieldInfo;
    private final MonotonicWriter blocks;
    private final long start;
    // The block being filled, held until it is full because its layout depends on all of its terms.
    private final BlockTermState[] pending = new BlockTermState[BLOCK];
    private final int[] docs = new int[BLOCK];
    private final int[] steps = new int[BLOCK];
    private byte[] scratch = new byte[0];
    private int pendingCount;
    private int numTerms;
    private long sumDocFreq;

    TermStateWriter(IndexOutput terms, IndexOutput navigation, PushPostingsWriterBase postings, FieldInfo fieldInfo) {
        this.terms = terms;
        this.postings = postings;
        this.fieldInfo = fieldInfo;
        this.blocks = new MonotonicWriter(navigation);
        this.start = terms.getFilePointer();
    }

    void add(int docFreq, BlockTermState state) throws IOException {
        assert state.docFreq == docFreq;
        pending[pendingCount++] = state;
        numTerms++;
        sumDocFreq += docFreq;
        if (pendingCount == BLOCK) {
            flushBlock();
        }
    }

    private void flushBlock() throws IOException {
        if (pendingCount == 0) {
            return;
        }
        blocks.add(terms.getFilePointer());
        boolean singletons = true;
        int max = 0;
        for (int i = 0; i < pendingCount; i++) {
            if (pending[i].docFreq != 1) {
                singletons = false;
                break;
            }
            docs[i] = PostingsCodec.singletonDoc(pending[i]);
            max = Math.max(max, docs[i]);
        }
        if (singletons) {
            writeSingletons(max);
        } else {
            terms.writeByte((byte) GENERAL);
            boolean absolute = true;
            for (int i = 0; i < pendingCount; i++) {
                final BlockTermState state = pending[i];
                terms.writeVInt(state.docFreq);
                if (state.docFreq == 1) {
                    terms.writeVInt(PostingsCodec.singletonDoc(state));
                } else {
                    postings.encodeTerm(terms, fieldInfo, state, absolute);
                    absolute = false;
                }
            }
        }
        Arrays.fill(pending, 0, pendingCount, null);
        pendingCount = 0;
    }

    private void writeSingletons(int max) throws IOException {
        final int absoluteBits = ByteArrayInts.bitsRequired(max);
        final int absoluteLength = ByteArrayInts.bitPackedLength(pendingCount, absoluteBits);
        // The steps between neighbours, less the smallest of them, so that a regular step costs no bits at all.
        long least = Long.MAX_VALUE;
        long most = Long.MIN_VALUE;
        for (int i = 1; i < pendingCount; i++) {
            final long step = (long) docs[i] - docs[i - 1];
            least = Math.min(least, step);
            most = Math.max(most, step);
        }
        if (pendingCount > 1 && most - least <= Integer.MAX_VALUE) {
            final int deltaBits = ByteArrayInts.bitsRequired((int) (most - least));
            final int deltaLength = ByteArrayInts.vIntLength(docs[0]) + vLongLength(zigZag(least)) + ByteArrayInts.bitPackedLength(
                pendingCount - 1,
                deltaBits
            );
            if (deltaBits <= MAX_PACKED_BITS && deltaLength < absoluteLength) {
                for (int i = 1; i < pendingCount; i++) {
                    steps[i - 1] = (int) ((long) docs[i] - docs[i - 1] - least);
                }
                final int packed = ByteArrayInts.bitPackedLength(pendingCount - 1, deltaBits);
                scratch = ArrayUtil.growNoCopy(scratch, packed);
                ByteArrayInts.writeBitPacked(steps, pendingCount - 1, deltaBits, scratch, 0);
                terms.writeByte((byte) (DELTA + deltaBits));
                terms.writeVInt(docs[0]);
                terms.writeZLong(least);
                terms.writeBytes(scratch, 0, packed);
                return;
            }
        }
        scratch = ArrayUtil.growNoCopy(scratch, absoluteLength);
        ByteArrayInts.writeBitPacked(docs, pendingCount, absoluteBits, scratch, 0);
        terms.writeByte((byte) (ABSOLUTE + absoluteBits));
        terms.writeBytes(scratch, 0, absoluteLength);
    }

    private static long zigZag(long value) {
        return (value << 1) ^ (value >> 63);
    }

    private static int vLongLength(long value) {
        return (70 - Long.numberOfLeadingZeros(value | 1)) / 7;
    }

    int numTerms() {
        return numTerms;
    }

    long sumDocFreq() {
        return sumDocFreq;
    }

    long offset() {
        return start;
    }

    /** The bytes written, which ends the block being filled. */
    long length() throws IOException {
        flushBlock();
        return terms.getFilePointer() - start;
    }

    MonotonicWriter.Table finish() throws IOException {
        flushBlock();
        return blocks.finish();
    }
}
