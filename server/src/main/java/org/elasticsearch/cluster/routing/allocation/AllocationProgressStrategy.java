/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.elasticsearch.cluster.routing.ShardRouting;

/**
 * How an allocator is told that a shard has been assigned or relocated, and asked whether it should go on making changes. Real
 * allocation leaves each shard in flight and never stops the allocator. A simulation can instead start each shard as soon as the
 * allocator initializes it (a new copy or a relocation target), so that the allocator can decide further changes against the simulated
 * result of the earlier ones, and a single {@code allocate()} makes many changes. The allocator treats a shard that comes back started
 * as a change that is already applied, and so ends the iteration and starts another to decide with its effect in place. The strategy
 * decides when the allocator stops making changes ({@link #shouldBreak()}).
 */
public interface AllocationProgressStrategy {

    /**
     * The default strategy, for real allocation: shards are left in flight and the allocator makes a single iteration.
     */
    AllocationProgressStrategy DEFAULT = new AllocationProgressStrategy() {};

    /**
     * Called for each shard the allocator has just initialized, as a new copy or as the target of a relocation. An implementation may start
     * it and update the simulated {@link org.elasticsearch.cluster.ClusterInfo} on the {@link RoutingAllocation} to reflect it.
     *
     * @param initializingShard the new copy or relocation target, in state INITIALIZING
     * @return the started shard routing, or {@code initializingShard} itself if it is left in flight
     */
    default ShardRouting shardInitialized(ShardRouting initializingShard) {
        return initializingShard;
    }

    /**
     * Whether the allocator should stop making changes and leave its loop of iterations now, like {@code break}. It may be asked after any
     * change, including between the moves of a batch, but is never asked before the allocator has made a change in the current call, so
     * that every call makes progress before it honours conditions such as newer input arriving.
     */
    default boolean shouldBreak() {
        return false;
    }
}
