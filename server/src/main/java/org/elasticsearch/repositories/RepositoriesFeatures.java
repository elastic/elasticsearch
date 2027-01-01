/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories;

import org.elasticsearch.features.FeatureSpecification;
import org.elasticsearch.features.NodeFeature;

import java.util.Set;

public class RepositoriesFeatures implements FeatureSpecification {
    /**
     * Every node can apply a change of {@code max_number_of_snapshots} without recreating the repository. Older nodes close and recreate
     * it, which interrupts any restore in progress.
     */
    public static final NodeFeature DYNAMIC_MAX_NUMBER_OF_SNAPSHOTS = new NodeFeature("repositories.max_number_of_snapshots.dynamic");

    @Override
    public Set<NodeFeature> getFeatures() {
        return Set.of(DYNAMIC_MAX_NUMBER_OF_SNAPSHOTS);
    }
}
