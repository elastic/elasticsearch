/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

/**
 * Who is reporting. A hosted identity has all five values: the node id comes from the node itself; the deployment id, cluster id,
 * cloud provider and region are injected by Cloud through settings. Hosted records that have no cluster id are dropped downstream,
 * and the Usage API rejects a whole batch that contains a record with an incomplete identity, so nothing is built from an identity
 * that is not {@link #isComplete() complete}.
 * <p>
 * A {@link #local() local} identity is complete with the node id alone: the on-prem usage store stamps the cluster's own UUID, so
 * none of the Cloud values exists or is needed.
 */
public record SourceIdentity(String nodeId, String deploymentId, String clusterId, String provider, String region, boolean local) {

    /** A hosted identity. */
    public SourceIdentity(String nodeId, String deploymentId, String clusterId, String provider, String region) {
        this(nodeId, deploymentId, clusterId, provider, region, false);
    }

    /** The identity for the local store sink. */
    public static SourceIdentity local(String nodeId) {
        return new SourceIdentity(nodeId, null, null, null, null, true);
    }

    /**
     * What the log lines call the "deployment" of this reporter, so that all the lines of one node can be joined: the deployment id
     * of a hosted node, the node id of a local one (there is no deployment id there).
     */
    public String logLabel() {
        return local ? nodeId : deploymentId;
    }

    /** True when every value that the flavor needs is present, which is what is needed to attribute a record. */
    public boolean isComplete() {
        if (local) {
            return isPresent(nodeId);
        }
        return isPresent(nodeId) && isPresent(deploymentId) && isPresent(clusterId) && isPresent(provider) && isPresent(region);
    }

    private static boolean isPresent(String value) {
        return value != null && value.isBlank() == false;
    }
}
