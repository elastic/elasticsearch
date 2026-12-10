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
 * as a change that is already applied, and so decides what to do next, including whether to make another pass, for itself.
 */
public interface AllocationProgressStrategy {

    /**
     * The default strategy, for real allocation: shards are left in flight and the allocator makes a single iteration.
     */
    AllocationProgressStrategy DEFAULT = new AllocationProgressStrategy() {};

    /** What the allocator does next within its loop of iterations, like the loop statements of the same names. */
    enum Flow {
        /**
         * Proceed with the next step in the current iteration
         */
        STEP,
        /**
         * Skip the rest of the iteration and start a new one if {@link #shouldContinue()}
         */
        CONTINUE,
        /**
         * Exit the loop immediately. A strategy that returns this must also return {@code false} from {@link #shouldContinue()}.
         */
        BREAK
    }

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
     * Whether the allocator should start another iteration of the moveShards, balance loop
     */
    default boolean shouldContinue() {
        return false;
    }

    /**
     * What the allocator does next, asked after each step of an iteration (and after assigning unassigned shards, if it assigned any), so
     * that the strategy can end an iteration, or the loop, once the allocator has made a change.
     */
    default Flow flow() {
        return Flow.STEP;
    }
}
