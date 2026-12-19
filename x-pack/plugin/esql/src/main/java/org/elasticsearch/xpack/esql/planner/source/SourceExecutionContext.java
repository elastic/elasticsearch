/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

import org.elasticsearch.xpack.esql.core.expression.FoldContext;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * What {@link SourceCompiler} needs to know about one shard.
 */
public interface SourceExecutionContext {
    /** The shard, as the source operators index it. */
    int shardIndex();

    /** What this shard can do, which can differ from the other shards of the query. */
    SourceCapabilities capabilities();

    SourceCostModel costs();

    FoldContext foldContext();
}
