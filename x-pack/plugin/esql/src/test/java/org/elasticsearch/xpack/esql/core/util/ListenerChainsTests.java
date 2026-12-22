/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.util;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;

public class ListenerChainsTests extends ESTestCase {

    /**
     * The first step adds a warning and completes on another thread before it returns, so the chain is complete while
     * the second step and the final listener are still to be attached. The warning must still reach the final listener.
     */
    public void testWarningReachesListenerWhenStepCompletesOnAnotherThreadBeforeReturning() {
        String expectedWarning = "warning from another thread";
        AtomicReference<List<String>> observedWarnings = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();

        ListenerChains.<Integer, Integer>runChain(1, start -> start.<Integer>andThen((l, input) -> completeOnAnotherThread(() -> {
            HeaderWarning.addWarning("{}", expectedWarning);
            l.onResponse(input + 1);
        })).andThenApply(input -> input * 10), ActionListener.wrap(result -> {
            assertEquals(20, result.intValue());
            observedWarnings.set(List.copyOf(threadContext.getResponseHeaders().getOrDefault("Warning", List.of())));
        }, failure::set));

        assertNull(failure.get());
        assertNotNull(observedWarnings.get());
        assertThat(observedWarnings.get(), hasItem(containsString(expectedWarning)));
    }

    private void completeOnAnotherThread(Runnable runnable) {
        Thread worker = new Thread(() -> {
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                runnable.run();
            }
        });
        worker.start();
        safeJoin(worker);
    }
}
