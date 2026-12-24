/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.cluster;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.core.TimeValue;

/**
 * Interface that a cluster state update task can implement to indicate that it wishes to be notified when the update has been acked by
 * (some subset of) the nodes in the cluster. Nodes ack a cluster state update after successfully applying the resulting state. Note that
 * updates which do not change the cluster state are automatically reported as acked by all nodes without checking to see whether there are
 * any nodes that have not already applied this state.
 */
public interface ClusterStateAckListener {

    /**
     * Called to determine the nodes from which an acknowledgement is expected.
     * <p>
     * This method will be called multiple times to determine the set of acking nodes, so it is crucial for it to return consistent results:
     * Given the same listener instance and the same node parameter, the method implementation should return the same result.
     *
     * @return {@code true} if and only if this task will wait for an ack from the given node.
     */
    boolean mustAck(DiscoveryNode discoveryNode);

    /**
     * Called once all the selected nodes have acknowledged the cluster state update request. Must be very lightweight execution, since it
     * is executed on the cluster service thread.
     */
    void onAllNodesAcked();

    /**
     * Called after all the selected nodes have acknowledged the cluster state update request but at least one of them failed. Must be very
     * lightweight execution, since it is executed on the cluster service thread.
     *
     * @param e exception representing the failure.
     */
    void onAckFailure(Exception e);

    /**
     * Called if the acknowledgement timeout defined by {@link #ackTimeout()} expires while still waiting for an acknowledgement from one
     * or more of the selected nodes.
     */
    void onAckTimeout();

    /**
     * @return the time to wait for a full set of acknowledgements, measured from the start of publication, after the new state
     *         has been computed and serialized. The timeout takes effect at commit, when a quorum of master-eligible nodes has
     *         accepted the state. If the deadline has already passed at commit, the acknowledgement outcome is a timeout.
     *         <p>
     *         The master only notifies this listener after publication succeeds, which includes applying the state on the master.
     *         Thus {@link #onAckTimeout()} may run after the deadline. If publication fails, even after commit, the task receives
     *         {@link ClusterStateTaskListener#onFailure(Exception)} instead and this listener is not notified.
     *         <p>
     *         {@link TimeValue#ZERO} records a timeout at commit without waiting for node acknowledgements. It still waits for
     *         successful publication before calling {@link #onAckTimeout()}. {@link TimeValue#MINUS_ONE} waits indefinitely for
     *         acknowledgements.
     */
    TimeValue ackTimeout();

}
