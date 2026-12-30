/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.query;

import org.apache.lucene.search.Query;
import org.apache.lucene.search.TopDocs;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.internal.SearchContext;

import java.io.IOException;

/**
 * Collects top hits for a shard using the reader that Elasticsearch will use for fetch.
 * Implementations must be thread-safe and produce results equivalent to searching the supplied
 * query on the supplied searcher, including any restrictions imposed by its reader.
 */
@FunctionalInterface
public interface ShardTopDocsProvider {
    /**
     * Return the best {@code numHits} matches of the rewritten query, or {@code null} to let Elasticsearch
     * collect the hits. An empty result means that the query was handled. Exceptions fail the shard search.
     * <p>
     * Return plain {@link TopDocs} containing distinct, live document IDs relative to this reader.
     * Leave the shard index unset. Scores must be finite and non-negative. Order hits by descending score
     * then ascending document ID.
     * The total hit count must be accurate up to {@code trackTotalHitsUpTo}, which can also be
     * {@link SearchContext#TRACK_TOTAL_HITS_DISABLED} or {@link SearchContext#TRACK_TOTAL_HITS_ACCURATE}.
     * Elasticsearch takes ownership of the returned hits and may cache the result.
     * <p>
     * Do not retain the searcher or unwrap its reader. Check {@link ContextIndexSearcher#checkCancelled()}
     * periodically while searching.
     */
    @Nullable
    TopDocs search(ContextIndexSearcher searcher, Query query, int numHits, int trackTotalHitsUpTo) throws IOException;
}
