/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.elasticsearch.compute.pass.PassStage;

import java.io.IOException;

/** A stage that knows the segments of a Lucene source: it can be prepared for a segment and can say where its next candidate is. */
public interface SegmentStage extends PassStage {
    /**
     * Builds what this stage needs for {@code leaf} before its first window. It is called inside the scope that the source operator
     * holds for the leaf, which is when memory that a Lucene scorer charges to the circuit breaker is charged to that scope, and the
     * operator releases it. A stage that builds such a scorer on its first window instead would charge it where nobody releases it.
     */
    default void prepare(LeafReaderContext leaf) throws IOException {}

    /**
     * The first doc of {@code leaf} at or after {@code from} that this stage could keep, or {@link DocIdSetIterator#NO_MORE_DOCS}. A
     * stage that cannot tell answers {@code from}. The pass skips the windows before the answer, so it must never be later than the
     * first doc the stage keeps. Asking moves a stage forward: later calls and windows must not start before {@code from}.
     */
    default int nextCandidate(LeafReaderContext leaf, int from) throws IOException {
        return from;
    }
}
