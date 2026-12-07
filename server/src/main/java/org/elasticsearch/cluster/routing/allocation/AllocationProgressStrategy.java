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
 * result of the earlier ones, and a single {@code allocate()} makes many changes.
 */
public interface AllocationProgressStrategy {

    /** Never stops the allocator and leaves shards as they are, as when allocating for real. */
    AllocationProgressStrategy NEVER_STOPS = new AllocationProgressStrategy() {
        @Override
        public ShardRouting shardMoved(ShardRouting initializingShard) {
            return initializingShard;
        }

        @Override
        public boolean startsShardsInline() {
            return false;
        }

        @Override
        public boolean shouldContinue() {
            return true;
        }
    };

    /**
     * Leaves shards in flight, and stops the allocator once it has made a change, because a simulation that does not start shards must see
     * a change before it decides on another. It relies on the allocator asking {@link #shouldContinue()} only after a change.
     */
    AllocationProgressStrategy STOPS_AFTER_FIRST_CHANGE = new AllocationProgressStrategy() {
        @Override
        public ShardRouting shardMoved(ShardRouting initializingShard) {
            return initializingShard;
        }

        @Override
        public boolean startsShardsInline() {
            return false;
        }

        @Override
        public boolean shouldContinue() {
            return false;
        }
    };

    /** The strategy to use when shards are not started inline, see {@link #STOPS_AFTER_FIRST_CHANGE}. */
    static AllocationProgressStrategy stopsAfterFirstChange() {
        return STOPS_AFTER_FIRST_CHANGE;
    }

    /**
     * Whether {@link #shardMoved} starts every shard it is told of, so that nothing is left in flight and the allocator can decide its next
     * change against the simulated result of the last. The allocator then ends each pass at its first change, so that the next pass starts
     * again with that change in place.
     */
    boolean startsShardsInline();

    /**
     * Called for each shard the allocator has just initialized, as a new copy or as the target of a relocation. An implementation may start
     * it and update the simulated {@link org.elasticsearch.cluster.ClusterInfo} on the {@link RoutingAllocation} to reflect it. The
     * allocator treats a different routing as one that was started, and so as a change that is already applied. A different routing is
     * returned if and only if {@link #startsShardsInline()}.
     *
     * @param initializingShard the new copy or relocation target, in state INITIALIZING
     * @return the started shard routing, or {@code initializingShard} itself if it is left in flight
     */
    ShardRouting shardMoved(ShardRouting initializingShard);

    /**
     * Whether the allocator should carry on making changes within this call. It is asked wherever the allocator may stop early, but only
     * once it has made a change since it was last asked, so it is never asked before the first change. Once it has said {@code false} the
     * allocator makes no further changes and returns. This bounds the time between the simulation's own checks, for example that its
     * result is still wanted.
     */
    boolean shouldContinue();
}
