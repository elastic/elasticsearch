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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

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
        assertThat(
            safeAwaitFailure(Void.class, future::addListener),
            instanceOf(PendingReplicationActions.ReplicationCancelledByPrimaryCloseException.class)
        );
    }

    public void testActionAddedAfterCloseWillBeCancelledWithPrimaryClosed() {
        final String allocationId = UUIDs.randomBase64UUID();
        if (randomBoolean()) {
            pendingReplication.acceptNewTrackedAllocationIds(Collections.singleton(allocationId));
        }
        pendingReplication.close();
        final SubscribableListener<Void> future = new SubscribableListener<>();
        pendingReplication.addPendingAction(allocationId, new TestAction(future));
        assertThat(
            safeAwaitFailure(Void.class, future::addListener),
            instanceOf(PendingReplicationActions.ReplicationCancelledByPrimaryCloseException.class)
        );
    }

    /**
     * Assert an action is cancelled with a primary closed exception when it's added for an allocation id from a replication group
     * accepted after the close.
     */
    public void testActionAddedForGroupAcceptedAfterCloseWillBeCancelledWithPrimaryClosed() {
        final Set<String> allocationIds = Set.copyOf(randomList(1, 5, UUIDs::randomBase64UUID));
        pendingReplication.close();
        pendingReplication.acceptNewTrackedAllocationIds(allocationIds);
        final SubscribableListener<Void> future = new SubscribableListener<>();
        pendingReplication.addPendingAction(randomFrom(allocationIds), new TestAction(future));
        assertThat(
            safeAwaitFailure(Void.class, future::addListener),
            instanceOf(PendingReplicationActions.ReplicationCancelledByPrimaryCloseException.class)
        );
    }

    /**
     * Assert every action added while the primary closes is cancelled with a primary closed exception, and every action added while the
     * replicas leave the group is cancelled with an index shard closed exception. It uses real threads because the window is inside
     * close(), where no test code runs.
     */
    public void testActionsAddedWhileCloseOrGroupChangeRacesAreCancelled() {
        record PendingAdd(String allocationId, TestAction action, SubscribableListener<Void> listener) {}

        final List<String> allocationIds = randomList(200, 500, UUIDs::randomBase64UUID);
        pendingReplication.acceptNewTrackedAllocationIds(Set.copyOf(allocationIds));
        final int adders = between(2, 4);
        final List<List<PendingAdd>> addsByThread = new ArrayList<>();
        for (int thread = 0; thread < adders; thread++) {
            final List<PendingAdd> adds = new ArrayList<>();
            for (String allocationId : allocationIds) {
                final SubscribableListener<Void> listener = new SubscribableListener<>();
                adds.add(new PendingAdd(allocationId, new TestAction(listener), listener));
            }
            addsByThread.add(adds);
        }
        final boolean closes = randomBoolean();
        final CountDownLatch firstAddDone = new CountDownLatch(1);

        // Task 0 closes or changes the group once an add has landed, and the other tasks keep adding.
        startInParallel(adders + 1, task -> {
            if (task == 0) {
                safeAwait(firstAddDone);
                if (closes) {
                    pendingReplication.close();
                } else {
                    pendingReplication.acceptNewTrackedAllocationIds(Set.of());
                }
            } else {
                for (PendingAdd add : addsByThread.get(task - 1)) {
                    pendingReplication.addPendingAction(add.allocationId(), add.action());
                    firstAddDone.countDown();
                }
            }
        });

        final Class<? extends Exception> expected = closes
            ? PendingReplicationActions.ReplicationCancelledByPrimaryCloseException.class
            : IndexShardClosedException.class;
        for (List<PendingAdd> adds : addsByThread) {
            for (PendingAdd add : adds) {
                assertThat(
                    "action for allocation id [" + add.allocationId() + "]",
                    safeAwaitFailure(Void.class, add.listener()::addListener),
                    instanceOf(expected)
                );
            }
        }
    }

    private class TestAction extends RetryableAction<Void> {

        private final boolean succeed;
        private final Exception retryable = new Exception();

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
