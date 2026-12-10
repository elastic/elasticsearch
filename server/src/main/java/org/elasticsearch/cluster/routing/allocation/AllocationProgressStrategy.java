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
 * result of the earlier ones, and a single {@code allocate()} makes many changes. The strategy also decides when the allocator stops
 * making changes ({@link #shouldBreak()}) and reports whether it has applied changes ({@link #hasAppliedChanges()}), from which the allocator
 * derives when to end an iteration and start another.
 */
public interface AllocationProgressStrategy {

    /**
     * The default strategy, for real allocation: shards are left in flight and the allocator makes a single iteration.
     */
    AllocationProgressStrategy DEFAULT = new AllocationProgressStrategy() {};

    /**
     * Called at the start of each balancing iteration
     */
    default void startBalancerIteration() {}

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
     * change, including between the moves of a batch.
     */
    default boolean shouldBreak() {
        return false;
    }

    /**
     * Whether the changes made in the current iteration have been applied, so that decisions made before them are out of date. A strategy
     * that starts shards inline answers {@code true} once it has started one in this iteration. One that leaves shards in flight answers
     * {@code false}.
     * <p>
     * The allocator ends the iteration when a step completes and this is {@code true}, so that the remaining steps do not decide against
     * out of date state, and then starts another iteration, unless {@link #shouldBreak()} is {@code true} or a throttled rebalance has left
     * its model out of step with the routing table. It is not asked between the moves of a batch.
     */
    default boolean hasAppliedChanges() {
        return false;
    }
}
