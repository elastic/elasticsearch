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
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.search.SearchPhaseFailure;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.client.internal.RemoteClusterClient;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.IntStream;

public class QueryRewriteAsyncActionTests extends ESTestCase {
    private static final String CONSUMER_ERROR = "Mesa no tink so";
    private static final String ACTION_ERROR = "it's a trap!";

    private static ThreadPool threadPool = null;

    @BeforeClass
    public static void initThreadPool() {
        threadPool = new TestThreadPool(getTestClass().getName());
    }

    @AfterClass
    public static void cleanupThreadPool() {
        if (threadPool != null) {
            threadPool.shutdownNow();
        }
    }

    public void testRewrite() throws IOException, InterruptedException {
        TestRewritable testRewritable = new TestRewritable(false, false);

        SetOnce<Boolean> hasRun = new SetOnce<>();
        ActionListener<Void> listener = new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {
                hasRun.set(true);
            }

            @Override
            public void onFailure(Exception e) {
                throw new AssertionError(e);
            }
        };

        TestRewritable rewritten = rewrite(testRewritable, listener);

        assertTrue(hasRun.get());

        // we check the number of actions that were executed
        assertEquals(rewritten.numberOfAsyncActions(), testRewritable.execCounter().intValue());
        // we check that for each action, all consumers were executed
        assertEquals(rewritten.expectedAsyncResults(), rewritten.actualAsyncResults());
    }

    public void testRewriteWithConsumerFailure() throws IOException, InterruptedException {
        TestRewritable testRewritable = new TestRewritable(true, false);
        checkRewriteFailure(testRewritable, CONSUMER_ERROR);
    }

    public void testRewriteWithActionFailure() throws IOException, InterruptedException {
        TestRewritable testRewritable = new TestRewritable(false, true);
        checkRewriteFailure(testRewritable, ACTION_ERROR);
    }

    public void testScopedContextsShareWorkAndTaskButKeepInferenceStateSeparate() {
        QueryRewriteContext owner = new QueryRewriteContext(null, new NoOpNodeClient(threadPool), System::currentTimeMillis);
        ResolvedIndices indices = new ResolvedIndices(Map.of(), null, Map.of());
        QueryRewriteContext first = owner.withResolvedIndices(indices);
        QueryRewriteContext second = owner.withResolvedIndices(indices);
        owner.setHasAnyLocalInferenceFields(true);
        first.setHasAnyLocalInferenceFields(false);
        assertNull(second.getHasAnyLocalInferenceFields());
        assertFalse(first.getHasAnyLocalInferenceFields());
        assertTrue(owner.getHasAnyLocalInferenceFields());
        assertSame(indices, first.getResolvedIndices());

        AtomicInteger cancellationChecks = new AtomicInteger();
        owner.setCancellationCheck(cancellationChecks::incrementAndGet);
        first.getCancellationCheck().run();
        assertEquals(1, cancellationChecks.get());
        TaskId parent = new TaskId("node", 42);
        owner.setParentTask(parent);
        AtomicInteger ordinaryActions = new AtomicInteger();
        first.registerAsyncAction((client, listener) -> {
            assertEquals(parent, ((ParentTaskAssigningClient) client).getParentTask());
            ordinaryActions.incrementAndGet();
            listener.onResponse(null);
        });
        AtomicInteger uniqueActions = new AtomicInteger();
        AtomicInteger consumers = new AtomicInteger();
        for (QueryRewriteContext context : List.of(owner, first, second)) {
            context.registerUniqueAsyncAction(new TestQueryRewriteAsyncAction(1, uniqueActions, false), result -> {
                assertEquals(1, result.intValue());
                consumers.incrementAndGet();
            });
        }
        PlainActionFuture<Void> completion = new PlainActionFuture<>();
        owner.executeAsyncActions(completion);
        assertNull(completion.actionGet());
        assertEquals(1, ordinaryActions.get());
        assertEquals(1, uniqueActions.get());
        assertEquals(3, consumers.get());
        assertFalse(owner.hasAsyncActions());
        assertFalse(first.hasAsyncActions());

        SearchPhaseFailure failure = new SearchPhaseFailure("query", new IllegalStateException("partial failure"));
        first.addPhaseFailures(List.of(failure));
        assertEquals(List.of(failure), owner.phaseFailures());
        assertSame(owner.phaseFailures(), second.phaseFailures());

        // The memory limits of lookups apply to the whole request, scopes included
        LookupReservation reservation = new LookupReservation(new NoopCircuitBreaker("test"));
        first.setLookupReservation(reservation);
        assertSame(reservation, owner.lookupReservation());
        assertSame(reservation, second.lookupReservation());
        assertSame(
            owner.getOrCreateSharedState(AtomicInteger.class, AtomicInteger::new),
            second.getOrCreateSharedState(AtomicInteger.class, AtomicInteger::new)
        );
    }

    public void testScopedAsyncFailureCompletesOwner() {
        QueryRewriteContext owner = new QueryRewriteContext(null, new NoOpNodeClient(threadPool), null);
        QueryRewriteContext scope = owner.withResolvedIndices(new ResolvedIndices(Map.of(), null, Map.of()));
        AtomicInteger actions = new AtomicInteger();
        scope.registerUniqueAsyncAction(new TestQueryRewriteAsyncAction(1, actions, true), ignored -> fail("must fail"));
        PlainActionFuture<Void> completion = new PlainActionFuture<>();

        owner.executeAsyncActions(completion);

        assertTrue(completion.isDone());
        assertEquals(ACTION_ERROR, expectThrows(IllegalStateException.class, completion::actionGet).getMessage());
        assertEquals(1, actions.get());
        assertFalse(owner.hasAsyncActions());
    }

    private void checkRewriteFailure(TestRewritable testRewritable, String expectedError) throws IOException, InterruptedException {
        SetOnce<Exception> listenerException = new SetOnce<>();
        ActionListener<Void> listener = new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {
                throw new AssertionError("Should not be called");
            }

            @Override
            public void onFailure(Exception e) {
                listenerException.set(e);
            }
        };
        rewrite(testRewritable, listener);

        assertTrue(listenerException.get() instanceof IllegalStateException);
        assertEquals(expectedError, listenerException.get().getMessage());
    }

    /**
     * At most {@link QueryRewriteContext#MAX_CONCURRENT_FETCHES} actions that fetch a document run at a time, alongside the other actions
     * of the round, and another one starts once one of them completes.
     */
    public void testDocumentFetchesRunAFewAtATime() {
        QueryRewriteContext ctx = new QueryRewriteContext(null, new NoOpNodeClient(threadPool), null);
        int fetches = between(2, 3 * QueryRewriteContext.MAX_CONCURRENT_FETCHES);
        List<ActionListener<Integer>> started = new ArrayList<>();
        Set<Integer> fetched = new HashSet<>();
        for (int i = 0; i < fetches; i++) {
            ctx.registerUniqueAsyncAction(new TestDocumentFetch(i, started::add), fetched::add);
        }
        int otherActions = between(0, 5);
        AtomicInteger otherActionsRun = new AtomicInteger();
        for (int i = 0; i < otherActions; i++) {
            ctx.registerUniqueAsyncAction(new TestQueryRewriteAsyncAction(i, otherActionsRun, false), result -> {});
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
            started.get(completed).onResponse(completed);
        }
        assertTrue(round.isDone());
        assertEquals(fetches, fetched.size());
    }

    /**
     * Once a fetch has failed the round nothing would use the documents of the fetches still to run, so they do not run.
     */
    public void testDocumentFetchesStopOnceAFetchFails() {
        QueryRewriteContext ctx = new QueryRewriteContext(null, new NoOpNodeClient(threadPool), null);
        List<ActionListener<Integer>> started = new ArrayList<>();
        for (int i = between(QueryRewriteContext.MAX_CONCURRENT_FETCHES + 1, 3 * QueryRewriteContext.MAX_CONCURRENT_FETCHES); i > 0; i--) {
            ctx.registerUniqueAsyncAction(new TestDocumentFetch(i, started::add), result -> {});
        }

        PlainActionFuture<Void> round = new PlainActionFuture<>();
        ctx.executeAsyncActions(round);
        started.get(0).onFailure(new IllegalStateException(ACTION_ERROR));
        assertEquals(ACTION_ERROR, expectThrows(IllegalStateException.class, round::actionGet).getMessage());
        for (int i = 1; i < QueryRewriteContext.MAX_CONCURRENT_FETCHES; i++) {
            started.get(i).onResponse(i);
        }
        assertEquals(QueryRewriteContext.MAX_CONCURRENT_FETCHES, started.size());
    }

    /**
     * The fetches that are running when another action fails the round complete, and the fetches after them do not run.
     */
    public void testDocumentFetchesStopOnceAnotherActionFails() {
        QueryRewriteContext ctx = new QueryRewriteContext(null, new NoOpNodeClient(threadPool), null);
        List<ActionListener<Integer>> started = new ArrayList<>();
        for (int i = between(QueryRewriteContext.MAX_CONCURRENT_FETCHES + 1, 3 * QueryRewriteContext.MAX_CONCURRENT_FETCHES); i > 0; i--) {
            ctx.registerUniqueAsyncAction(new TestDocumentFetch(i, started::add), result -> {});
        }
        SetOnce<ActionListener<?>> otherAction = new SetOnce<>();
        ctx.registerAsyncAction((client, listener) -> otherAction.set(listener));

        PlainActionFuture<Void> round = new PlainActionFuture<>();
        ctx.executeAsyncActions(round);
        otherAction.get().onFailure(new IllegalStateException(ACTION_ERROR));
        assertEquals(ACTION_ERROR, expectThrows(IllegalStateException.class, round::actionGet).getMessage());
        for (int i = 0; i < QueryRewriteContext.MAX_CONCURRENT_FETCHES; i++) {
            started.get(i).onResponse(i);
        }
        assertEquals(QueryRewriteContext.MAX_CONCURRENT_FETCHES, started.size());
    }

    /**
     * A cancelled request has no use for its documents, so the fetches still to run when it is cancelled do not run.
     */
    public void testDocumentFetchesStopOnceCancelled() {
        QueryRewriteContext ctx = new QueryRewriteContext(null, new NoOpNodeClient(threadPool), null);
        AtomicBoolean cancelled = new AtomicBoolean();
        ctx.setCancellationCheck(() -> {
            if (cancelled.get()) {
                throw new TaskCancelledException("cancelled");
            }
        });
        List<ActionListener<Integer>> started = new ArrayList<>();
        for (int i = between(QueryRewriteContext.MAX_CONCURRENT_FETCHES + 1, 3 * QueryRewriteContext.MAX_CONCURRENT_FETCHES); i > 0; i--) {
            ctx.registerUniqueAsyncAction(new TestDocumentFetch(i, started::add), result -> {});
        }

        PlainActionFuture<Void> round = new PlainActionFuture<>();
        ctx.executeAsyncActions(round);
        cancelled.set(true);
        assertFalse(round.isDone());
        started.get(0).onResponse(0);
        expectThrows(TaskCancelledException.class, round::actionGet);
        assertEquals(QueryRewriteContext.MAX_CONCURRENT_FETCHES, started.size());
    }

    private TestRewritable rewrite(TestRewritable testRewritable, ActionListener<Void> listener) throws IOException, InterruptedException {
        QueryRewriteContext ctx = new QueryRewriteContext(null, new NoOpNodeClient(threadPool), null);
        TestRewritable rewritten = Rewriteable.rewrite(testRewritable, ctx);
        assertEquals(0, testRewritable.execCounter().intValue());
        assertEquals(testRewritable, rewritten);
        assertTrue(ctx.hasAsyncActions());

        CountDownLatch latch = new CountDownLatch(1);
        ctx.executeAsyncActions(ActionListener.wrap(r -> {
            latch.countDown();
            listener.onResponse(null);
        }, e -> {
            latch.countDown();
            listener.onFailure(e);
        }));

        if (latch.await(1, TimeUnit.SECONDS) == false) {
            fail("Timed out waiting for async actions");
        }

        return rewritten;
    }

    public static final class TestQueryRewriteAsyncAction extends QueryRewriteAsyncAction<Integer, TestQueryRewriteAsyncAction> {

        private final Integer label;
        private final SetOnce<Boolean> hasRun = new SetOnce<>();
        private final AtomicInteger execCounter;
        private final boolean shouldFail;

        public TestQueryRewriteAsyncAction(Integer label, AtomicInteger execCounter, boolean shouldFail) {
            this.label = label;
            this.execCounter = execCounter;
            this.shouldFail = shouldFail;
        }

        @Override
        protected void execute(Client client, ActionListener<Integer> listener) {
            // we expect that an action is executed only once
            hasRun.set(true);
            // we increment the global counter of how many actions were executed
            execCounter.incrementAndGet();
            if (shouldFail) {
                listener.onFailure(new IllegalStateException(ACTION_ERROR));
            } else {
                listener.onResponse(label);
            }
        }

        @Override
        public int doHashCode() {
            return Objects.hashCode(label);
        }

        @Override
        public boolean doEquals(TestQueryRewriteAsyncAction other) {
            return Objects.equals(label, other.label);
        }
    }

    /**
     * An action that fetches a document, which hands its listener to the test instead of completing it.
     */
    private static final class TestDocumentFetch extends QueryRewriteAsyncAction<Integer, TestDocumentFetch> {

        private final int label;
        private final Consumer<ActionListener<Integer>> onExecute;

        TestDocumentFetch(int label, Consumer<ActionListener<Integer>> onExecute) {
            this.label = label;
            this.onExecute = onExecute;
        }

        @Override
        protected boolean fetchesDocument() {
            return true;
        }

        @Override
        protected void execute(Client client, ActionListener<Integer> listener) {
            onExecute.accept(listener);
        }

        @Override
        public int doHashCode() {
            return label;
        }

        @Override
        public boolean doEquals(TestDocumentFetch other) {
            return label == other.label;
        }
    }

    public static final class TestQueryRewriteRemoteAsyncAction extends QueryRewriteRemoteAsyncAction<
        Integer,
        TestQueryRewriteRemoteAsyncAction> {

        private final Integer label;
        private final SetOnce<Boolean> hasRun = new SetOnce<>();
        private final AtomicInteger execCounter;
        private final boolean shouldFail;

        public TestQueryRewriteRemoteAsyncAction(String clusterAlias, Integer label, AtomicInteger execCounter, boolean shouldFail) {
            super(clusterAlias);
            this.label = label;
            this.execCounter = execCounter;
            this.shouldFail = shouldFail;
        }

        @Override
        protected void execute(RemoteClusterClient client, ThreadContext threadContext, ActionListener<Integer> listener) {
            // we expect that an action is executed only once
            hasRun.set(true);
            // we increment the global counter of how many actions were executed
            execCounter.incrementAndGet();
            if (shouldFail) {
                listener.onFailure(new IllegalStateException(ACTION_ERROR));
            } else {
                listener.onResponse(label);
            }
        }

        @Override
        public int doHashCode() {
            return Objects.hashCode(label);
        }

        @Override
        public boolean doEquals(TestQueryRewriteRemoteAsyncAction other) {
            return Objects.equals(label, other.label);
        }
    }

    public static final class TestRewritable implements Rewriteable<TestRewritable> {

        private final Map<Integer, Set<Integer>> actualAsyncResults = new HashMap<>();
        private final Map<Integer, Set<Integer>> expectedAsyncResults = new HashMap<>();
        private final int numberOfAsyncActions = randomIntBetween(1, 10);
        private final AtomicInteger execCounter = new AtomicInteger();
        private final boolean failConsumer;
        private final boolean failAction;

        TestRewritable(boolean failConsumer, boolean failAction) {
            this.failConsumer = failConsumer;
            this.failAction = failAction;
        }

        @Override
        public TestRewritable rewrite(QueryRewriteContext ctx) throws IOException {
            if (actualAsyncResults.isEmpty() == false) {
                return this;
            }

            // pick a random step where either the consumer or the action will fail
            int failedActionStep = randomIntBetween(0, numberOfAsyncActions - 1);

            // we generate a random number of async actions
            // for each action, we generate a random number of consumers
            // when a consumer is executed, it adds its label to actualAsyncResults
            IntStream.range(0, numberOfAsyncActions).forEach(actionLabel -> {
                // generate labels for consumers
                Set<Integer> consumerLabels = new HashSet<>();
                IntStream.range(0, randomIntBetween(1, 10)).forEach(consumerLabels::add);
                expectedAsyncResults.put(actionLabel, consumerLabels);

                // pick a random consumer that we should fail if needed
                int failedConsumerLabel = randomFrom(consumerLabels);

                QueryRewriteAsyncAction<Integer, ?> action = createAsyncAction(actionLabel, failedActionStep);
                consumerLabels.forEach(consumerLabel -> {
                    SetOnce<Boolean> hasRun = new SetOnce<>();
                    ctx.registerUniqueAsyncAction(
                        // we register the same action multiple times
                        action,
                        (result) -> {
                            // a consumer is executed only once
                            hasRun.set(true);

                            if (failConsumer && failedActionStep == actionLabel && failedConsumerLabel == consumerLabel) {
                                throw new IllegalStateException(CONSUMER_ERROR);
                            }

                            // when a consumer is executed, we add its label to the results map
                            actualAsyncResults.computeIfAbsent(result, k -> new HashSet<>()).add(consumerLabel);
                        }
                    );
                });
            });
            return this;
        }

        public Map<Integer, Set<Integer>> actualAsyncResults() {
            return actualAsyncResults;
        }

        public Map<Integer, Set<Integer>> expectedAsyncResults() {
            return expectedAsyncResults;
        }

        public int numberOfAsyncActions() {
            return numberOfAsyncActions;
        }

        public AtomicInteger execCounter() {
            return execCounter;
        }

        private QueryRewriteAsyncAction<Integer, ?> createAsyncAction(int actionLabel, int failedActionStep) {
            return randomBoolean()
                ? new TestQueryRewriteAsyncAction(actionLabel, execCounter, failAction && failedActionStep == actionLabel)
                : new TestQueryRewriteRemoteAsyncAction(
                    randomAlphaOfLengthBetween(5, 10),
                    actionLabel,
                    execCounter,
                    failAction && failedActionStep == actionLabel
                );
        }
    }
}
