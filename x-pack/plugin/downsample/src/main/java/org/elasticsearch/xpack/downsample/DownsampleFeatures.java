/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.downsample;

import org.elasticsearch.features.FeatureSpecification;
import org.elasticsearch.features.NodeFeature;

import java.util.Set;

public class DownsampleFeatures implements FeatureSpecification {

    /**
     * Marks the fix for a bug where two consecutive structural resets within the same downsample bucket
     * caused the same (field, timestamp) pair to be emitted twice in the reset boundary document,
     * producing an {@code XContentParseException: Duplicate field} and permanently failing the shard
     * downsample task.
     */
    public static final NodeFeature CUMULATIVE_HISTOGRAM_CONSECUTIVE_RESETS_FIX = new NodeFeature(
        "downsample.cumulative_histogram_consecutive_resets_fix"
    );

    /**
     * Marks the nodes that know {@link MarkDownsampleShardCompletedAction}. A shard-level task only records its completion in the target
     * index metadata once every node has this feature, otherwise the master might not know the action.
     */
    public static final NodeFeature COMPLETED_SHARDS = new NodeFeature("downsample.completed_shards");

    /**
     * Marks the nodes that check the target index of a downsample request:
     * the caller cannot have privileges on the target that it lacks on the source
     * the target name cannot be reserved for system indices or system data streams.
     */
    public static final NodeFeature TARGET_INDEX_CHECKS = new NodeFeature("downsample.target_index_checks");

    /**
     * Marks the nodes that require the {@code create_index} privilege on a downsample target that does not exist yet, unless its name
     * is a generated downsample index name.
     */
    public static final NodeFeature TARGET_CREATION_CHECK = new NodeFeature("downsample.target_creation_check");

    @Override
    public Set<NodeFeature> getFeatures() {
        return Set.of(CUMULATIVE_HISTOGRAM_CONSECUTIVE_RESETS_FIX, COMPLETED_SHARDS);
    }

    @Override
    public Set<NodeFeature> getTestFeatures() {
        return Set.of(TARGET_INDEX_CHECKS, TARGET_CREATION_CHECK);
    }
}
