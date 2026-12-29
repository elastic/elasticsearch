/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.common.chunks;

import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BitSet;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils.OffsetAndScore;
import org.elasticsearch.xpack.inference.mapper.OffsetSourceField;
import org.elasticsearch.xpack.inference.mapper.OffsetSourceFieldMapper.OffsetSource;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper.SemanticFieldType;
import org.elasticsearch.xpack.inference.mapper.SemanticTextFieldMapper.SemanticTextFieldType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Scores the chunks of many parent documents of one segment, keeping the scoring state between them.
 * <p>
 * {@link SemanticTextChunkUtils#extractOffsetAndScores(BitSet, IndexVersion, LeafReader, SemanticFieldType, int, List)} builds a
 * {@link Weight}, a {@link Scorer} and a reader of the chunks' offsets for every parent, and on a scan that setup is most of the cost.
 * This keeps the {@link Weight} for its whole life, and the {@link Scorer} and the offsets reader for as long as documents come in
 * increasing order, so that parents read in increasing order walk the segment's chunks once. Both only move forward, so a document
 * before the last one builds them again from the kept {@link Weight}. For any order of calls the result is what the static helper
 * returns.
 * <p>
 * The last result is kept and returned again for the same document, because the offsets reader can't serve a document twice:
 * {@link OffsetSourceField.OffsetSourceLoader#advanceTo} consumes the position of each chunk it reads.
 * <p>
 * Nothing is built before the first call to {@link #scores}. Not thread-safe: use one instance per segment and reading thread.
 */
public final class LeafChunkScorer {
    private final BitSet parentBitSet;
    private final IndexVersion indexVersionCreated;
    private final LeafReader reader;
    private final SemanticFieldType fieldType;
    private final Query query;
    private final boolean legacyFormat;

    /** Built on the first call and kept for the life of this scorer. */
    private Weight weight;

    // The forward-only state; positioned is false when it has to be built
    private Scorer scorer;
    private DocIdSetIterator iterator;
    @Nullable
    private OffsetSourceField.OffsetSourceLoader offsets;
    private boolean positioned;

    // The last document's result
    private int lastDocId = -1;
    private List<OffsetAndScore> lastScores = List.of();

    private int scorersBuilt;

    /**
     * @param parentBitSet the segment's bit set of parent documents, as built from the field's {@code parentTypeFilter()}
     * @param indexVersionCreated the version the index was created with, used to decode the stored offsets
     * @param reader the segment
     * @param fieldType the field whose chunks are scored
     * @param leafQueries the queries that score a chunk
     */
    public LeafChunkScorer(
        BitSet parentBitSet,
        IndexVersion indexVersionCreated,
        LeafReader reader,
        SemanticFieldType fieldType,
        List<Query> leafQueries
    ) {
        this.parentBitSet = parentBitSet;
        this.indexVersionCreated = indexVersionCreated;
        this.reader = reader;
        this.fieldType = fieldType;
        // The query the static helper builds
        BooleanQuery.Builder bq = new BooleanQuery.Builder().add(fieldType.getChunksField().nestedTypeFilter(), BooleanClause.Occur.FILTER);
        for (Query leafQuery : leafQueries) {
            bq.add(leafQuery, BooleanClause.Occur.SHOULD);
        }
        this.query = bq.build();
        this.legacyFormat = fieldType instanceof SemanticTextFieldType stft && stft.useLegacyFormat();
    }

    /**
     * The scored chunks of the parent {@code docId}, in chunk order, as an unmodifiable list. A caller that sorts them has to sort a
     * copy: the list is also what this returns for the same document again.
     */
    public List<OffsetAndScore> scores(int docId) throws IOException {
        if (docId == lastDocId) {
            // The scorer and the offsets are already past this document
            return lastScores;
        }
        if (docId < lastDocId) {
            // The scorer and the offsets only move forward; the weight is kept
            reset();
        }
        boolean success = false;
        try {
            List<OffsetAndScore> scores = scoreForward(docId);
            lastDocId = docId;
            lastScores = scores;
            success = true;
            return scores;
        } finally {
            if (success == false) {
                // Where a failure left the scorer or the offsets is unknown
                reset();
                lastDocId = -1;
                lastScores = List.of();
            }
        }
    }

    private void reset() {
        scorer = null;
        iterator = null;
        offsets = null;
        positioned = false;
    }

    private List<OffsetAndScore> scoreForward(int docId) throws IOException {
        if (positioned == false) {
            if (weight == null) {
                weight = new IndexSearcher(reader).createWeight(query, ScoreMode.COMPLETE, 1);
            }
            scorer = weight.scorer(reader.getContext());
            iterator = scorer == null ? null : scorer.iterator();
            // Without a scorer no chunk is read, so the offsets, a postings reader per source field, are not opened
            if (scorer != null && legacyFormat == false) {
                Terms terms = reader.terms(fieldType.getOffsetsField().fullPath());
                offsets = terms == null ? null : OffsetSourceField.loader(terms);
            }
            scorersBuilt++;
            positioned = true;
        }
        // The static helper returns no chunks for a segment where none matches, or without offsets
        if (scorer == null || (legacyFormat == false && offsets == null)) {
            return List.of();
        }
        // The static helper advances to the previous parent itself, which is the same: a parent never matches the nested filter
        int firstChunk = docId > 0 ? parentBitSet.prevSetBit(docId - 1) + 1 : 0;
        // Advancing to a target at or before the current document breaks the iterator's contract, and after a parent without chunks,
        // or the last chunk of the previous parent, the iterator may already be on this block or a later one
        if (iterator.docID() < firstChunk) {
            iterator.advance(firstChunk);
        }
        if (iterator.docID() >= docId) {
            return List.of();
        }
        List<OffsetAndScore> results = new ArrayList<>();
        int index = 0;
        do {
            OffsetSource offset = legacyFormat ? null : offsets.advanceTo(iterator.docID(), indexVersionCreated);
            if (legacyFormat == false && offset == null) {
                throw new IllegalStateException(
                    "Cannot highlight field [" + fieldType.name() + "], missing offsets for doc [" + docId + "]"
                );
            }
            results.add(new OffsetAndScore(index++, offset, scorer.score()));
        } while (iterator.nextDoc() < docId);
        return Collections.unmodifiableList(results);
    }

    /** How many times the scorer and the offsets reader were built, for tests that check they are kept. */
    int scorersBuilt() {
        return scorersBuilt;
    }
}
