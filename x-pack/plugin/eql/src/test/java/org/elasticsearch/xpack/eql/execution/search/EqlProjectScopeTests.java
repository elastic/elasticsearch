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
import org.elasticsearch.test.ESTestCase;

import java.util.List;

import static org.hamcrest.Matchers.containsString;

public class EqlProjectScopeTests extends ESTestCase {
    public void testRejectsChangedProjectsAndAliasRetargeting() {
        TargetProjects expected = scope("a", "id-a");
        assertRetryable(expected, scope("b", "id-b"));
        assertRetryable(expected, scope("a", "id-b"));
        assertRetryable(expected, TargetProjects.EMPTY);
        assertRetryable(expected, null);
    }

    public void testAcceptsSameScopeDespiteMetadataChanges() {
        TargetProjects expected = scope("a", "id-a");
        TargetProjects actual = new TargetProjects(null, expected.linkedProjects(), null, true);
        EqlProjectScope.ensureSame(expected, actual);
        EqlProjectScope.ensureSame(null, null);
    }

    private static void assertRetryable(TargetProjects expected, TargetProjects actual) {
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> EqlProjectScope.ensureSame(expected, actual)
        );
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, e.status());
        assertThat(e.getMessage(), containsString("retry the query"));
    }

    static TargetProjects scope(String alias, String id) {
        return new TargetProjects(null, List.of(new ProjectRoutingInfo(ProjectId.fromId(id), "elasticsearch", alias, "org", null)));
    }
}
