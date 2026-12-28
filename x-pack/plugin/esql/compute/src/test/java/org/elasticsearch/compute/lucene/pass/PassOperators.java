/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TermQuery;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests.MockShardContext;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;

import java.io.IOException;
import java.util.List;

/** Builds the source operators of the pass tests: a Lucene query that matches docs, and a pass the operator runs over them. */
final class PassOperators {
    private PassOperators() {}

    static NativeStage nativeStage(IndexSearcher searcher, Query query) throws IOException {
        return NativeStage.of(searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1f));
    }

    static Query category(String value) {
        return new TermQuery(new Term("category", value));
    }

    static LuceneSourceOperator.Factory factory(
        MockShardContext shard,
        Query query,
        PassSource pass,
        DataPartitioning partitioning,
        int maxPageSize,
        int limit,
        int minDocsPerSlice
    ) {
        return new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ignored -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            partitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            1,
            maxPageSize,
            limit,
            false,
            () -> 0L,
            minDocsPerSlice,
            QueryWarnings.EMIT
        ).runPass(pass);
    }
}
