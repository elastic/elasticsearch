/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.elasticsearch.index.seqno.LocalCheckpointTracker;

/** Creates {@link InternalEngine}s with a lower limit of documents in the shard, whose constructor is package-private. */
public class MaxDocsEngineFactory implements EngineFactory {

    private final int maxDocs;

    public MaxDocsEngineFactory(int maxDocs) {
        this.maxDocs = maxDocs;
    }

    @Override
    public Engine newReadWriteEngine(EngineConfig config) {
        return new InternalEngine(config, maxDocs, LocalCheckpointTracker::new);
    }
}
