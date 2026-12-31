/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.codec.tsdb;

import java.io.IOException;

/**
 * Prefetches the ordinals of one multi-valued field stored in a layout the producer cannot prefetch itself,
 * and resolves the ordinals of a batch of documents so the producer can prefetch their terms.
 *
 * <p>The multi-valued counterpart of {@link OrdinalPrefetcher}, with one more step because a document's
 * ordinals are located before they are read. The producer calls the four methods in order for each batch,
 * as successive prefetch steps: each may read only what the ones before it prefetched. An instance belongs
 * to one opened doc values and is not thread-safe.
 */
public interface SortedSetOrdinalPrefetcher {

    /**
     * Prefetches what locates the documents of {@code docs[from, to)} in the layout, reading nothing.
     *
     * @param docs the batch, in ascending order
     * @return whether it prefetched anything
     */
    boolean prefetchLocators(int[] docs, int from, int to) throws IOException;

    /**
     * Prefetches what says where the ordinals of each document of {@code docs[from, to)} are.
     *
     * @param docs the batch, in ascending order
     * @return whether it prefetched anything
     */
    boolean prefetchOrdinalBounds(int[] docs, int from, int to) throws IOException;

    /**
     * Prefetches the ordinals of {@code docs[from, to)}.
     *
     * @param docs the batch, in ascending order
     * @return whether it prefetched anything
     */
    boolean prefetchOrdinals(int[] docs, int from, int to) throws IOException;

    /**
     * Resolves the ordinals of the documents of {@code docs[from, to)}.
     *
     * @param docs the batch, in ascending order
     * @return every ordinal of every document of the batch, in document order; an ordinal that several
     *         documents have is repeated
     */
    long[] resolve(int[] docs, int from, int to) throws IOException;
}
