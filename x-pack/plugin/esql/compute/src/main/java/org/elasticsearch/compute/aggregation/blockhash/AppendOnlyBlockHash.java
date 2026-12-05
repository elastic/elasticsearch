/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.PartitionedHashTable.PartitionSplitter;
import org.elasticsearch.common.util.PartitionedHashTable.PartitionedHashKeys;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasable;

/**
 * The append-only side of a {@link PartitionedBlockHash}: every row becomes a new group.
 * Duplicate keys are removed later, when the partitions are combined in the final.
 */
public abstract class AppendOnlyBlockHash implements Releasable {
    public abstract boolean canAppend(Page page);

    public abstract void append(Page page);

    public abstract int numKeys();

    public abstract long estimatedBytesForPartitioning();

    public abstract PartitionedHashKeys splitPartition(CircuitBreaker breaker, PartitionSplitter partitionSplitter);

    public abstract void clear();
}
