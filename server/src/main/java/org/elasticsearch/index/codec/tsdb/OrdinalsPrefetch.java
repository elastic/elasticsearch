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
 * The prefetch of a sorted column's ordinals for a batch of documents, which then reads the ordinals it prefetched.
 *
 * <p>A sorted column prefetches in three steps: what locates its ordinals, the ordinals of the batch, and then the
 * blocks of the terms dictionary those ordinals point to. Only the last step is the column's own; how ordinals are laid
 * out is up to the {@link SortedOrdinalCodec}. So its {@link SortedOrdinalReader#ordinalsPrefetch} supplies the first
 * two steps, and the ordinals for the third. The column does not prefetch ordinals whose reader supplies none.
 *
 * <p>Like {@link org.elasticsearch.lucene.store.PrefetchableDocValues}, a batch's documents are in ascending order and
 * prefetching never moves the column.
 */
public interface OrdinalsPrefetch {

    /**
     * Prefetches, whole, what locating the ordinals of any document reads, such as the presence of a sparse column or
     * a block index.
     *
     * @return whether it prefetched anything
     */
    boolean prefetchTables() throws IOException;

    /**
     * Prefetches the ordinals of {@code docs[from, to)}, reading only what {@link #prefetchTables} prefetched.
     *
     * @return whether it prefetched anything
     */
    boolean prefetchOrdinals(int[] docs, int from, int to) throws IOException;

    /** How many documents of the batch last given to {@link #prefetchOrdinals} have an ordinal. */
    int count();

    /**
     * The ordinal of the {@code i}-th document of the batch that has one, for {@code i} in {@code [0, count())},
     * reading only what was prefetched.
     */
    long ordinal(int i) throws IOException;
}
