/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.core.Releasable;

import java.io.IOException;

/** Loads columns for the docs of a window that are still in play, for the stages that read them and for the carried columns. */
public interface DocColumns extends Releasable {
    /**
     * {@code field} for each of {@code docs}, which are ascending doc ids of {@code leaf}, one block position per doc. The caller
     * closes the block.
     */
    Block load(String field, LeafReaderContext leaf, int[] docs) throws IOException;

    /**
     * The doc ids of {@code docs}, which are ascending doc ids of {@code leaf}, as a doc block of this shard, for an evaluator that
     * reads the index itself, such as the Lucene query of a full-text function. The caller closes the block.
     */
    default Block docs(LeafReaderContext leaf, int[] docs) {
        throw new UnsupportedOperationException("these columns have no doc ids");
    }

    @Override
    default void close() {}
}
