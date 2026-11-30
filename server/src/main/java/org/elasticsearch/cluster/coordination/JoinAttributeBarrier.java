/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.coordination;

import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNode;

import java.util.Set;

/**
 * Decides whether a node may join the cluster, based on the cluster state and on attributes the node reports about itself. A node computes
 * its {@link #joinAttributes} each time it tries to join, so they can reflect configuration that changes while it runs, such as reloaded
 * secure settings. The master runs {@link #check} in the cluster state update that adds the node, against the state the node is added
 * to, so the state can't change between the check and the node joining.
 */
@FunctionalInterface
public interface JoinAttributeBarrier {

    /**
     * Returns this node's join attributes, sent together with those of every other barrier. Called each time this node tries to join,
     * possibly concurrently and sometimes under the coordinator's mutex, so it must be cheap, thread-safe and must not throw. A join
     * request with different attributes isn't deduplicated against a pending one, so the attributes should only change when the node's
     * configuration does. Attributes must not be secret, since join requests are logged.
     */
    default Set<String> joinAttributes() {
        return Set.of();
    }

    /**
     * Throws an {@link IllegalStateException} or {@link IllegalArgumentException} if {@code node} must not join a cluster with
     * {@code state}. Any other exception also rejects only this node, and is logged as a warning. {@code joinAttributes} is what the
     * joining node reports about itself. Only called for nodes that aren't in {@code state} yet, so a node that rejoins without
     * restarting, for example after the master changes, isn't checked again. Not called for nodes on versions that don't send join
     * attributes, so a missing attribute means the node lacks it.
     */
    void check(DiscoveryNode node, Set<String> joinAttributes, ClusterState state);
}
