/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.action;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.inference.Model;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.inference.services.TaskSettingsRequiringTransportVersion;

/**
 * Prevents endpoints from being created or updated with task settings that not every node in a (mixed version) cluster can read.
 * Without this check a node that doesn't know a newly added task setting would drop it when the endpoint is serialized to it,
 * and the endpoint would silently behave differently depending on which node serves a request.
 */
final class TaskSettingsClusterSupport {

    private TaskSettingsClusterSupport() {}

    static void ensureAllNodesSupportTaskSettings(Model model, ClusterState state) {
        if (model.getTaskSettings() instanceof TaskSettingsRequiringTransportVersion restricted
            && state.getMinTransportVersion().supports(restricted.requiredTransportVersion()) == false) {
            throw new ElasticsearchStatusException(
                "The task settings of inference endpoint [{}] are not supported by all nodes in the cluster; "
                    + "please complete upgrades before using these task settings",
                RestStatus.BAD_REQUEST,
                model.getInferenceEntityId()
            );
        }
    }
}
