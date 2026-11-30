/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.pass;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.core.Releasable;

import java.io.IOException;

/** Loads columns for the positions of a window that are still in play, for the stages that read them and for the carried columns. */
public interface BatchColumns extends Releasable {
    /**
     * {@code field} for each of {@code positions}, which are ascending positions of {@code window}, one block position per position.
     * The caller closes the block.
     */
    Block load(String field, Window window, int[] positions) throws IOException;

    @Override
    default void close() {}
}
