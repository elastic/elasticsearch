/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.allocation;

import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.snapshots.RestoreService;

public final class StatelessRestoreInProgressUpdater extends RestoreService.RestoreInProgressUpdater {

    /**
     * Do not mark the restore shard failed on {@code DECIDERS_NO}. Unlike in stateful, that status can be transient.
     */
    @Override
    public void unassignedInfoUpdated(ShardRouting unassignedShard, UnassignedInfo newUnassignedInfo) {}
}
