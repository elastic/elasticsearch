/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.search.DocIdSetIterator;
import org.elasticsearch.compute.lucene.query.LuceneOperator.LuceneScorer;
import org.elasticsearch.core.Nullable;

import java.io.IOException;

/**
 * Skips the blocks of a {@link DocValuesSkipper} whose values all fall outside a range, ahead of a {@link LuceneScorer}.
 */
final class BlockSkipper {
    private final LuceneScorer scorer;
    private final Thread thread = Thread.currentThread();
    @Nullable
    private final DocValuesSkipper skipper;

    BlockSkipper(LuceneScorer scorer, String field, boolean missingFirst) throws IOException {
        this.scorer = scorer;
        LeafReader reader = scorer.leafReaderContext().reader();
        var newSkipper = reader.getDocValuesSkipper(field);
        if (newSkipper == null || missingFirst && newSkipper.docCount() != reader.maxDoc()) {
            this.skipper = null;
        } else {
            this.skipper = newSkipper;
        }
    }

    boolean matches(LuceneScorer scorer) {
        return this.scorer == scorer && thread == Thread.currentThread();
    }

    /**
     * Advances the scorer to the next block that may contain a value that doesn't sort after {@code bound}, like {@link #skip}.
     */
    int skipBeyond(boolean ascending, long bound, int numDocs) throws IOException {
        return skip(ascending ? Long.MIN_VALUE : bound, ascending ? bound : Long.MAX_VALUE, numDocs);
    }

    /**
     * Advances the scorer to the next block that may contain a value in the inclusive range.
     * Returns the number of documents to score, capped at {@code numDocs}, or zero if no block remains.
     * If block skipping is unavailable, returns {@code numDocs}.
     */
    int skip(long minValue, long maxValue, int numDocs) throws IOException {
        if (skipper == null) {
            return numDocs;
        }
        if (skipper.minValue() > maxValue || skipper.maxValue() < minValue) {
            scorer.markAsDone();
            return 0;
        }
        if (scorer.position() > skipper.maxDocID(0)) {
            skipper.advance(scorer.position());
        }
        skipper.advance(minValue, maxValue);
        int firstDoc = skipper.minDocID(0);
        if (firstDoc == DocIdSetIterator.NO_MORE_DOCS) {
            scorer.markAsDone();
            return 0;
        }
        scorer.skipTo(firstDoc);
        return Math.min(numDocs, skipper.maxDocID(0) - scorer.position() + 1);
    }
}
