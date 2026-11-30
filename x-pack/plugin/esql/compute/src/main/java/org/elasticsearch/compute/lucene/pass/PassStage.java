/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.core.Releasable;

import java.io.IOException;

/**
 * A stage of the pass a source runs on each window of a shard. A stage is given the {@link Batch} of a window, narrows its
 * {@link Selection} to the docs its predicate keeps, and asks the batch for the columns it reads. A doc whose predicate is false or
 * null is rejected, so a stage cannot be negated.
 * <p>
 * Windows of one segment arrive in ascending order. A stage works on the docs still in play, so what an earlier stage rejected costs
 * the later ones nothing. A pass keeps per-segment state, so one driver uses it and no two threads share it.
 */
public interface PassStage extends Releasable {
    /** Narrows the selection of {@code batch} to the docs this stage keeps. */
    void run(Batch batch) throws IOException;

    /**
     * Builds what this stage needs for {@code leaf} before its first window. It is called inside the scope that the source operator
     * holds for the leaf, which is when memory that a Lucene scorer charges to the circuit breaker is charged to that scope, and the
     * operator releases it. A stage that builds such a scorer on its first window instead would charge it where nobody releases it.
     */
    default void prepare(LeafReaderContext leaf) throws IOException {}

    /**
     * The first doc of {@code leaf} at or after {@code from} that this stage could keep, or {@link
     * org.apache.lucene.search.DocIdSetIterator#NO_MORE_DOCS}. A stage that cannot tell answers {@code from}. The pass skips the
     * windows before the answer, so it must never be later than the first doc the stage keeps. Asking moves a stage forward: later
     * calls and windows must not start before {@code from}.
     */
    default int nextCandidate(LeafReaderContext leaf, int from) throws IOException {
        return from;
    }

    @Override
    default void close() {}
}
