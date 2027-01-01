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
 * Prefetches the ordinals of one single-valued field stored in a layout other than the blocked one, and
 * resolves the ordinals of a batch of documents so the producer can prefetch their terms.
 *
 * <p>The producer prefetches the blocked layout itself. Any other layout is opaque to it, so the layout's
 * {@link SortedOrdinalReader} supplies one of these through {@link SortedOrdinalReader#ordinalPrefetcher}.
 * The producer calls the three methods in order for each batch, as successive prefetch steps: each may read
 * only what the ones before it prefetched. An instance belongs to one opened doc values and is not
 * thread-safe.
 */
public interface OrdinalPrefetcher {

    /**
     * Prefetches what locates the ordinals of {@code docs[from, to)}, reading nothing.
     *
     * @param docs the batch, in ascending order
     * @return whether it prefetched anything
     */
    boolean prefetchLocators(int[] docs, int from, int to) throws IOException;

    /**
     * Prefetches the ordinals of {@code docs[from, to)}, reading only what {@link #prefetchLocators} prefetched
     * for the same batch.
     *
     * @param docs the batch, in ascending order
     * @return whether it prefetched anything
     */
    boolean prefetchOrdinals(int[] docs, int from, int to) throws IOException;

    /**
     * Resolves the ordinals of the documents of {@code docs[from, to)} that have a value, reading only what
     * {@link #prefetchLocators} and {@link #prefetchOrdinals} prefetched for the same batch.
     *
     * @param docs the batch, in ascending order
     * @param ords receives the ordinals, in document order; at least {@code to - from} long
     * @return how many documents of the batch have a value, which is how many ordinals were written
     */
    int resolve(int[] docs, int from, int to, long[] ords) throws IOException;
}
