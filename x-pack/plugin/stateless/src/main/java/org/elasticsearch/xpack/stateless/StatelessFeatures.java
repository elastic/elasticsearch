/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.elasticsearch.features.FeatureSpecification;
import org.elasticsearch.features.NodeFeature;

import java.util.Set;

/**
 * Node features published by the stateless plugin.
 */
public class StatelessFeatures implements FeatureSpecification {

    /**
     * Marks nodes that handle commits whose generational files are stored in several batched compound commits. Before this feature,
     * every batched compound commit copied all live generational files forward, and an indexing node recovering a commit assumed that
     * all generational files of the commit were stored in the recovered batched compound commit. An indexing node must not reference
     * generational files from older batched compound commits unless every node in the cluster has this feature.
     */
    public static final NodeFeature GENERATIONAL_FILES_IN_MULTIPLE_BCCS = new NodeFeature("stateless.generational_files_in_multiple_bccs");

    @Override
    public Set<NodeFeature> getFeatures() {
        return Set.of(GENERATIONAL_FILES_IN_MULTIPLE_BCCS);
    }
}
