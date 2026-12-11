/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;

import java.io.IOException;

/**
 * Collects the top N documents of one shard for a driver of a {@link LuceneTopNSourceOperator}. The operator hands it the
 * slices of the shard it reads, one range of documents at a time, then emits the {@link #hits}.
 */
interface TopNCollector extends Releasable {
    ShardContext shardContext();

    /**
     * Collects the next range of documents of {@code scorer}, and marks the scorer done when the rest of its slice can't
     * compete.
     */
    void collect(LuceneOperator.LuceneScorer scorer) throws IOException;

    /**
     * The collected documents, best first. Called once, after the last {@link #collect}.
     */
    Hits hits();

    /**
     * Documents of a shard, best first.
     *
     * @param docs   the doc ids in the shard's reader
     * @param scores the score of each document, or {@code null} if the query doesn't need them
     */
    record Hits(int[] docs, @Nullable float[] scores) {
        static final Hits EMPTY = new Hits(new int[0], null);

        int size() {
            return docs.length;
        }
    }
}
