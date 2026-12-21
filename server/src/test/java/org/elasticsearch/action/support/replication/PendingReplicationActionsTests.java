/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.support.replication;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.RetryableAction;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.Collections;
import java.util.Set;

import static org.hamcrest.Matchers.instanceOf;

public class PendingReplicationActionsTests extends ESTestCase {

    private TestThreadPool threadPool;
    private ShardId shardId;
    private PendingReplicationActions pendingReplication;

    @Before
    public void initPendingReplication() throws Exception {
        shardId = new ShardId("index", UUIDs.randomBase64UUID(), 0);
        threadPool = new TestThreadPool(getTestName());
        pendingReplication = new PendingReplicationActions(shardId, threadPool);
    }

    @After
    public void closeThreadPool() throws Exception {
        terminate(threadPool);
    }

    public void testAllocationIdActionCanBeRun() {
        String allocationId = UUIDs.randomBase64UUID();
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        pendingReplication.acceptNewTrackedAllocationIds(Collections.singleton(allocationId));
        TestAction action = new TestAction(future);
        pendingReplication.addPendingAction(allocationId, action);
        action.run();
        future.actionGet();
        assertTrue(future.isDone());
    }

    public void testMissingAllocationIdActionWillBeCancelled() {
        String allocationId = UUIDs.randomBase64UUID();
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        TestAction action = new TestAction(future);
        pendingReplication.addPendingAction(allocationId, action);
        expectThrows(IndexShardClosedException.class, future::actionGet);
    }

    public void testAllocationIdActionWillBeCancelledIfTrackedAllocationChanges() {
        String allocationId = UUIDs.randomBase64UUID();
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        pendingReplication.acceptNewTrackedAllocationIds(Collections.singleton(allocationId));
        TestAction action = new TestAction(future, false);
        pendingReplication.addPendingAction(allocationId, action);
        action.run();
        pendingReplication.acceptNewTrackedAllocationIds(Collections.emptySet());
        expectThrows(IndexShardClosedException.class, future::actionGet);
    }

    public void testAllocationIdActionWillBeCancelledOnClose() {
        String allocationId = UUIDs.randomBase64UUID();
        SubscribableListener<Void> future = new SubscribableListener<>();
        pendingReplication.acceptNewTrackedAllocationIds(Collections.singleton(allocationId));
        TestAction action = new TestAction(future, false);
        pendingReplication.addPendingAction(allocationId, action);
        action.run();
        pendingReplication.close();
        assertThat(safeAwaitFailure(Void.class, future::addListener), instanceOf(PendingReplicationActions.PrimaryClosedException.class));
    }

    public void testActionAddedAfterCloseWillBeCancelledWithPrimaryClosed() {
        final String allocationId = UUIDs.randomBase64UUID();
        if (randomBoolean()) {
            pendingReplication.acceptNewTrackedAllocationIds(Collections.singleton(allocationId));
        }
        pendingReplication.close();
        final SubscribableListener<Void> future = new SubscribableListener<>();
        pendingReplication.addPendingAction(allocationId, new TestAction(future));
        assertThat(safeAwaitFailure(Void.class, future::addListener), instanceOf(PendingReplicationActions.PrimaryClosedException.class));
    }

    /**
     * Assert an action added for an allocation id of a replication group accepted after the close is cancelled with a primary closed
     * exception.
     */
    public void testActionAddedForGroupAcceptedAfterCloseWillBeCancelledWithPrimaryClosed() {
        final Set<String> allocationIds = Set.copyOf(randomList(1, 5, UUIDs::randomBase64UUID));
        pendingReplication.close();
        pendingReplication.acceptNewTrackedAllocationIds(allocationIds);
        final SubscribableListener<Void> future = new SubscribableListener<>();
        pendingReplication.addPendingAction(randomFrom(allocationIds), new TestAction(future));
        assertThat(safeAwaitFailure(Void.class, future::addListener), instanceOf(PendingReplicationActions.PrimaryClosedException.class));
    }

    /**
     * Assert an action is cancelled with a primary closed exception when the close lands between the lookup of its allocation id and the
     * re-check that follows adding it.
     */
    public void testActionAddedWhileCloseRacesIsCancelledWithPrimaryClosed() {
        final String allocationId = trackAllocationIdAmongOthers();
        final SubscribableListener<Void> future = new SubscribableListener<>();
        final TestAction action = new TestAction(future);
        action.runOnFirstHash(pendingReplication::close);
        pendingReplication.addPendingAction(allocationId, action);
        assertThat(safeAwaitFailure(Void.class, future::addListener), instanceOf(PendingReplicationActions.PrimaryClosedException.class));
    }

    /**
     * Assert an action is cancelled with an index shard closed exception, not a primary closed one, when its replica leaves the group
     * between the lookup of its allocation id and the re-check that follows adding it.
     */
    public void testActionAddedWhileReplicaLeavesGroupIsCancelledWithIndexShardClosed() {
        final String allocationId = trackAllocationIdAmongOthers();
        final SubscribableListener<Void> future = new SubscribableListener<>();
        final TestAction action = new TestAction(future);
        action.runOnFirstHash(() -> pendingReplication.acceptNewTrackedAllocationIds(Set.of()));
        pendingReplication.addPendingAction(allocationId, action);
        assertThat(safeAwaitFailure(Void.class, future::addListener), instanceOf(IndexShardClosedException.class));
    }

    private String trackAllocationIdAmongOthers() {
        final Set<String> allocationIds = Set.copyOf(randomList(1, 5, UUIDs::randomBase64UUID));
        pendingReplication.acceptNewTrackedAllocationIds(allocationIds);
        return randomFrom(allocationIds);
    }

    private class TestAction extends RetryableAction<Void> {

        private final boolean succeed;
        private final Exception retryable = new Exception();
        private Runnable beforeFirstHash;

        /** Runs the hook once, when this action is first hashed, which a concurrent set does while adding it. */
        private void runOnFirstHash(Runnable hook) {
            beforeFirstHash = hook;
        }

        @Override
        public boolean equals(Object o) {
            return this == o;
        }

        @Override
        public int hashCode() {
            if (beforeFirstHash != null) {
                final Runnable hook = beforeFirstHash;
                beforeFirstHash = null;
                hook.run();
            }
            return super.hashCode();
        }

        private TestAction(ActionListener<Void> listener) {
            this(listener, true);
        }

        private TestAction(ActionListener<Void> listener, boolean succeed) {
            super(
                logger,
                threadPool,
                TimeValue.timeValueMillis(1),
                TimeValue.timeValueMinutes(1),
                listener,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            this.succeed = succeed;
        }

        @Override
        public void tryAction(ActionListener<Void> listener) {
            if (succeed) {
                listener.onResponse(null);
            } else {
                listener.onFailure(retryable);
            }
        }

        @Override
        public boolean shouldRetry(Exception e) {
            return retryable == e;
        }
    }
}
