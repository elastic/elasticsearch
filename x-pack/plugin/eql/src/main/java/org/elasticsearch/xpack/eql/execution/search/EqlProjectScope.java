/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.execution.search;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.crossproject.ProjectRoutingInfo;
import org.elasticsearch.search.crossproject.TargetProjects;

import java.util.Map;
import java.util.stream.Collectors;

public final class EqlProjectScope {
    private EqlProjectScope() {}

    public static void ensureSame(TargetProjects expected, TargetProjects actual) {
        if (expected == null) {
            return;
        }
        if (actual == null || projectsByAlias(expected).equals(projectsByAlias(actual)) == false) {
            throw new ElasticsearchStatusException(
                "the projects targeted by project routing changed while the query was running; retry the query",
                RestStatus.SERVICE_UNAVAILABLE
            );
        }
    }

    private static Map<String, ProjectId> projectsByAlias(TargetProjects projects) {
        return projects.allProjects().collect(Collectors.toMap(ProjectRoutingInfo::projectAlias, ProjectRoutingInfo::projectId));
    }
}
