/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.compute.pass.AndStage;
import org.elasticsearch.compute.pass.PassStage;

import java.io.IOException;

/** Reaches the {@link SegmentStage}s of a stage tree: an {@link AndStage} passes the calls on to its children. */
final class SegmentStages {
    private SegmentStages() {}

    static void prepare(PassStage stage, LeafReaderContext leaf) throws IOException {
        if (stage instanceof AndStage and) {
            for (PassStage child : and.children()) {
                prepare(child, leaf);
            }
        } else if (stage instanceof SegmentStage segment) {
            segment.prepare(leaf);
        }
    }

    /** The furthest candidate of the segment stages of {@code stage}, which is {@code from} when it holds none. */
    static int nextCandidate(PassStage stage, LeafReaderContext leaf, int from) throws IOException {
        if (stage instanceof AndStage and) {
            int candidate = from;
            for (PassStage child : and.children()) {
                candidate = Math.max(candidate, nextCandidate(child, leaf, from));
            }
            return candidate;
        }
        return stage instanceof SegmentStage segment ? segment.nextCandidate(leaf, from) : from;
    }
}
