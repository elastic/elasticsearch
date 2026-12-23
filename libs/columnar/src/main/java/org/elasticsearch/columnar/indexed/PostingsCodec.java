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
import org.apache.lucene.codecs.PushPostingsWriterBase;
import org.apache.lucene.codecs.lucene104.Lucene104PostingsFormat.IntBlockTermState;
import org.apache.lucene.codecs.lucene104.Lucene104PostingsReader;
import org.apache.lucene.codecs.lucene104.Lucene104PostingsWriter;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.store.Directory;

import java.io.IOException;
import java.util.Map;

/**
 * The Lucene postings format an indexed column writes its doc lists with, on a frozen {@code byte} id recorded in the
 * column's metadata. A column never indexes more than {@link IndexOptions#DOCS}, so the files of a format that has
 * positions are never created.
 */
public enum PostingsCodec {

    /** {@code Lucene104PostingsFormat}; when Lucene moves it to its backward codecs, this id keeps naming it. */
    LUCENE104((byte) 0) {
        @Override
        PushPostingsWriterBase newWriter(SegmentWriteState state) throws IOException {
            return new Lucene104PostingsWriter(state);
        }

        @Override
        PostingsReaderBase newReader(SegmentReadState state) throws IOException {
            return new Lucene104PostingsReader(state);
        }
    };

    /** The codec new columns are written with. */
    public static final PostingsCodec CURRENT = LUCENE104;

    /** The suffix of a segment whose own is empty, which no segment of a per-field format has. */
    private static final String UNSUFFIXED = "cnp_0";

    private final byte id;

    PostingsCodec(byte id) {
        this.id = id;
    }

    /** The stable on-disk id; frozen once shipped. */
    public byte id() {
        return id;
    }

    abstract PushPostingsWriterBase newWriter(SegmentWriteState state) throws IOException;

    abstract PostingsReaderBase newReader(SegmentReadState state) throws IOException;

    /** The document of a term that holds one, which the postings format keeps in the state rather than in its doc file. */
    static int singletonDoc(BlockTermState state) {
        assert state.docFreq == 1 : state.docFreq;
        return ((IntBlockTermState) state).singletonDocID;
    }

    /** Makes {@code state} that of a term held by the one document {@code doc}, which is all a postings reader needs of it. */
    static void setSingleton(BlockTermState state, int doc) {
        state.docFreq = 1;
        state.totalTermFreq = 1;
        ((IntBlockTermState) state).singletonDocID = doc;
    }

    public static PostingsCodec fromId(byte id) {
        for (PostingsCodec codec : values()) {
            if (codec.id == id) {
                return codec;
            }
        }
        throw new IllegalArgumentException("unknown ColumNAR postings codec id [" + id + "]");
    }

    /**
     * The suffix the postings files carry. Lucene allows a suffix of two parts only, so it cannot say more than the segment's
     * own does; the extensions of the postings format already tell its files from the column's, and both sides derive it.
     */
    static String suffix(String segmentSuffix) {
        return segmentSuffix.isEmpty() ? UNSUFFIXED : segmentSuffix;
    }

    /** A write state for the postings files, whose fields are all {@link IndexOptions#DOCS} and so need no field infos. */
    static SegmentWriteState writeState(SegmentWriteState state, Directory directory) {
        return new SegmentWriteState(
            state.infoStream,
            directory,
            state.segmentInfo,
            FieldInfos.EMPTY,
            null,
            state.context,
            suffix(state.segmentSuffix)
        );
    }

    static SegmentReadState readState(SegmentReadState state) {
        return new SegmentReadState(state.directory, state.segmentInfo, FieldInfos.EMPTY, state.context, suffix(state.segmentSuffix));
    }

    /** What the postings format is told about a column: docs only, no norms, nothing else. */
    static FieldInfo fieldInfo(String name, int number) {
        return new FieldInfo(
            name,
            number,
            false,
            true,
            false,
            IndexOptions.DOCS,
            DocValuesType.NONE,
            DocValuesSkipIndexType.NONE,
            -1,
            Map.of(),
            0,
            0,
            0,
            0,
            VectorEncoding.FLOAT32,
            VectorSimilarityFunction.EUCLIDEAN,
            false,
            false
        );
    }
}
