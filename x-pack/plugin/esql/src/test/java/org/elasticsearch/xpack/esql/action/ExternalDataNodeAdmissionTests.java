/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.test.ESTestCase;

import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

public class ExternalDataNodeAdmissionTests extends ESTestCase {

    public void testClosePendingResponsesReleasesCompletedResponseOnInterruptAfterLostCancel() {
        EsqlQueryResponse response = new EsqlQueryResponse(
            List.of(),
            List.of(),
            0L,
            0L,
            null,
            false,
            null,
            false,
            false,
            ZoneOffset.UTC,
            0L,
            0L,
            null
        );
        PlainActionFuture<EsqlQueryResponse> future = new PlainActionFuture<>() {
            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                boolean cancelled = super.cancel(mayInterruptIfRunning);
                if (cancelled == false) {
                    Thread.currentThread().interrupt();
                }
                return cancelled;
            }
        };
        future.onResponse(response);
        List<ActionFuture<EsqlQueryResponse>> pending = new ArrayList<>(List.of(future));
        try {
            PendingEsqlResponseTestUtils.closePendingResponses(pending);
            assertFalse("completed response must be released despite interrupt after cancel", response.hasReferences());
            assertTrue("interrupt flag must be preserved", Thread.currentThread().isInterrupted());
            assertTrue(pending.isEmpty());
        } finally {
            if (response.hasReferences()) {
                response.close();
            }
            Thread.interrupted();
        }
    }
}
