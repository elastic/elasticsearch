/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The async actions of a rewrite that fetch a document, see {@link QueryRewriteContext#registerAsyncDocumentFetch}, run a few at a time.
 */
public class QueryRewriteContextDocumentFetchTests extends ESTestCase {

    private static final String ACTION_ERROR = "action failed";

    public void testDocumentFetchesAreAsyncActions() {
        QueryRewriteContext ctx = new QueryRewriteContext(null, null, null);
        assertFalse(ctx.hasAsyncActions());
        ctx.registerAsyncDocumentFetch((client, listener) -> listener.onResponse(null));
        assertTrue(ctx.hasAsyncActions());

        PlainActionFuture<Void> round = new PlainActionFuture<>();
        ctx.executeAsyncActions(round);
        round.actionGet();
        assertFalse("the round clears the fetches it ran", ctx.hasAsyncActions());
    }

    /**
     * At most {@link QueryRewriteContext#MAX_CONCURRENT_FETCHES} document fetches run at a time, alongside the other actions of the
     * round, and another one starts once one of them completes.
     */
    public void testDocumentFetchesRunAFewAtATime() {
        QueryRewriteContext ctx = new QueryRewriteContext(null, null, null);
        int fetches = between(2, 3 * QueryRewriteContext.MAX_CONCURRENT_FETCHES);
        List<ActionListener<?>> started = new ArrayList<>();
        for (int i = 0; i < fetches; i++) {
            ctx.registerAsyncDocumentFetch((client, listener) -> started.add(listener));
        }
        int otherActions = between(0, 5);
        AtomicInteger otherActionsRun = new AtomicInteger();
        for (int i = 0; i < otherActions; i++) {
            ctx.registerAsyncAction((client, listener) -> {
                otherActionsRun.incrementAndGet();
                listener.onResponse(null);
            });
        }

        PlainActionFuture<Void> round = new PlainActionFuture<>();
        ctx.executeAsyncActions(round);
        assertEquals("the other actions do not wait for the fetches", otherActions, otherActionsRun.get());
        for (int completed = 0; completed < fetches; completed++) {
            assertEquals(
                "a fetch starts once one of those running has completed",
                Math.min(fetches, completed + QueryRewriteContext.MAX_CONCURRENT_FETCHES),
                started.size()
            );
            assertFalse(round.isDone());
            started.get(completed).onResponse(null);
        }
        assertTrue(round.isDone());
        round.actionGet();
    }

    /**
     * Once a fetch has failed the round nothing would use the documents of the fetches still to run, so they do not run.
     */
    public void testDocumentFetchesStopOnceAFetchFails() {
        QueryRewriteContext ctx = new QueryRewriteContext(null, null, null);
        List<ActionListener<?>> started = new ArrayList<>();
        for (int i = between(QueryRewriteContext.MAX_CONCURRENT_FETCHES + 1, 3 * QueryRewriteContext.MAX_CONCURRENT_FETCHES); i > 0; i--) {
            ctx.registerAsyncDocumentFetch((client, listener) -> started.add(listener));
        }

        PlainActionFuture<Void> round = new PlainActionFuture<>();
        ctx.executeAsyncActions(round);
        started.get(0).onFailure(new IllegalStateException(ACTION_ERROR));
        assertEquals(ACTION_ERROR, expectThrows(IllegalStateException.class, round::actionGet).getMessage());
        for (int i = 1; i < QueryRewriteContext.MAX_CONCURRENT_FETCHES; i++) {
            started.get(i).onResponse(null);
        }
        assertEquals(QueryRewriteContext.MAX_CONCURRENT_FETCHES, started.size());
    }

    /**
     * The fetches that are running when another action fails the round complete, and the fetches after them do not run.
     */
    public void testDocumentFetchesStopOnceAnotherActionFails() {
        QueryRewriteContext ctx = new QueryRewriteContext(null, null, null);
        List<ActionListener<?>> started = new ArrayList<>();
        for (int i = between(QueryRewriteContext.MAX_CONCURRENT_FETCHES + 1, 3 * QueryRewriteContext.MAX_CONCURRENT_FETCHES); i > 0; i--) {
            ctx.registerAsyncDocumentFetch((client, listener) -> started.add(listener));
        }
        SetOnce<ActionListener<?>> otherAction = new SetOnce<>();
        ctx.registerAsyncAction((client, listener) -> otherAction.set(listener));

        PlainActionFuture<Void> round = new PlainActionFuture<>();
        ctx.executeAsyncActions(round);
        otherAction.get().onFailure(new IllegalStateException(ACTION_ERROR));
        assertEquals(ACTION_ERROR, expectThrows(IllegalStateException.class, round::actionGet).getMessage());
        for (int i = 0; i < QueryRewriteContext.MAX_CONCURRENT_FETCHES; i++) {
            started.get(i).onResponse(null);
        }
        assertEquals(QueryRewriteContext.MAX_CONCURRENT_FETCHES, started.size());
    }
}
