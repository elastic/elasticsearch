/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.streaming.DeleteStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.StreamId;

import static org.hamcrest.Matchers.containsString;

/**
 * Runs the stream GET and DELETE transport actions with ids that are not the id of a stored stream: every one is not found. The DELETE
 * deletes nothing yet.
 * <p>
 * This class is not limited to snapshot builds, unlike {@code TransportEsqlStreamGetResultsActionIT}, which tests reads of stored
 * streams. Keep it that way: it is the only integration test of the two actions that runs in a release build.
 */
public class EsqlStreamActionsIT extends AbstractEsqlIntegTestCase {

    private String streamId() {
        return new StreamId(
            new TaskId(clusterService().localNode().getId(), randomLongBetween(1, 1_000_000)),
            UUIDs.randomBase64UUID(random())
        ).encoded();
    }

    private static GetStreamResultRequest get(String id) {
        return new GetStreamResultRequest(id, 0, GetStreamResultRequest.NO_LIMIT, GetStreamResultRequest.NO_LIMIT, null)
            .withResultStreamListener(ActionListener.noop());
    }

    public void testGetIsNotFound() {
        String id = randomBoolean() ? streamId() : randomFrom("*", "_all", "a,b", "not base64 !", randomAlphaOfLength(10));
        expectThrows(
            ResourceNotFoundException.class,
            containsString(id),
            () -> client().execute(EsqlStreamGetResultAction.INSTANCE, get(id)).actionGet()
        );
    }

    public void testDeleteIsNotFound() {
        String id = randomBoolean() ? streamId() : randomFrom("*", "_all", "a,b", "not base64 !", randomAlphaOfLength(10));
        expectThrows(
            ResourceNotFoundException.class,
            containsString(id),
            () -> client().execute(EsqlStreamDeleteAction.INSTANCE, new DeleteStreamResultRequest(id)).actionGet()
        );
    }
}
