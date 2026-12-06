/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.core.Releasable;

public interface GroupingAggregatorState extends Releasable {
    void enableGroupIdTracking(SeenGroupIds seenGroupIds);

    /**
     * Clears every group so this state can be filled again as if it were new, keeping what it allocated.
     *
     * @param groups every group id used so far is below this
     * @return false if this state can't, in which case nothing changed and the caller has to make a new one
     */
    default boolean reset(int groups) {
        return false;
    }
}
