/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class SessionMemoryFieldsTests extends ESTestCase {

    public void testAnAuthFailureOfADependencyIsNotReportedAsTheCallers() {
        for (RestStatus status : new RestStatus[] { RestStatus.UNAUTHORIZED, RestStatus.FORBIDDEN }) {
            Exception cause = new ElasticsearchStatusException("Invalid API key", status);
            PlainActionFuture<String> future = new PlainActionFuture<>();
            SessionMemoryFields.dependencyFailureListener(future).onFailure(cause);
            Exception e = expectThrows(Exception.class, future::actionGet);
            assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.FAILED_DEPENDENCY));
            assertThat(e.getMessage(), containsString("Invalid API key"));
            assertThat(e.getCause(), sameInstance(cause));
        }
    }

    public void testOtherFailuresAndResponsesPassThrough() {
        Exception cause = new ElasticsearchStatusException("not found", RestStatus.NOT_FOUND);
        PlainActionFuture<String> failed = new PlainActionFuture<>();
        SessionMemoryFields.dependencyFailureListener(failed).onFailure(cause);
        assertThat(expectThrows(ElasticsearchStatusException.class, failed::actionGet), sameInstance(cause));

        PlainActionFuture<String> succeeded = new PlainActionFuture<>();
        SessionMemoryFields.dependencyFailureListener(succeeded).onResponse("ok");
        assertThat(succeeded.actionGet(), equalTo("ok"));
    }
}
