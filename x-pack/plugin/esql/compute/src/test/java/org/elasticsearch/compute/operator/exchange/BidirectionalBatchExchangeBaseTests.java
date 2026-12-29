/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.exchange;

import org.apache.lucene.util.Constants;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.compute.operator.ThreadCpuTimer;
import org.elasticsearch.test.ESTestCase;

import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The metered executor runs the tasks of one side of a batch exchange in its CPU tracker. It must not change what the thread pools
 * see: they call the failure and rejection hooks of an {@link AbstractRunnable}.
 */
public class BidirectionalBatchExchangeBaseTests extends ESTestCase {

    /** A side of an exchange with nothing but the executor, which is all that the metered executor uses. */
    private static BidirectionalBatchExchangeBase side(Executor executor) {
        return new BidirectionalBatchExchangeBase("session", null, executor, 1, null, null, Settings.EMPTY) {
            @Override
            public void close() {}
        };
    }

    public void testAbstractRunnablesKeepTheirHooks() {
        AtomicReference<Runnable> submitted = new AtomicReference<>();
        Executor metered = side(submitted::set).meteredExecutor();

        AtomicReference<Exception> failure = new AtomicReference<>();
        AtomicReference<Exception> rejection = new AtomicReference<>();
        AtomicInteger afters = new AtomicInteger();
        AbstractRunnable task = new AbstractRunnable() {
            @Override
            protected void doRun() {
                throw new IllegalStateException("boom");
            }

            @Override
            public void onFailure(Exception e) {
                failure.set(e);
            }

            @Override
            public void onRejection(Exception e) {
                rejection.set(e);
            }

            @Override
            public boolean isForceExecution() {
                return true;
            }

            @Override
            public void onAfter() {
                afters.incrementAndGet();
            }
        };
        metered.execute(task);

        assertThat("the pool must still see an AbstractRunnable", submitted.get(), instanceOf(AbstractRunnable.class));
        AbstractRunnable wrapper = (AbstractRunnable) submitted.get();
        assertTrue("the force execution flag is the task's", wrapper.isForceExecution());

        Exception rejected = new IllegalArgumentException("rejected");
        wrapper.onRejection(rejected);
        assertThat(rejection.get(), sameInstance(rejected));

        wrapper.run();
        assertThat("the failure of the task reaches its own hook", failure.get(), instanceOf(IllegalStateException.class));
        assertThat("the after hook of the task runs once", afters.get(), equalTo(1));
    }

    /** A pool that rejects a task calls its rejection hook and then its after hook, without running it. */
    public void testRejectedAbstractRunnablesGetTheirAfterHook() {
        AtomicReference<Runnable> submitted = new AtomicReference<>();
        Executor metered = side(submitted::set).meteredExecutor();
        AtomicInteger afters = new AtomicInteger();
        AtomicReference<Exception> rejection = new AtomicReference<>();
        metered.execute(new AbstractRunnable() {
            @Override
            protected void doRun() {
                throw new AssertionError("rejected tasks do not run");
            }

            @Override
            public void onFailure(Exception e) {
                throw new AssertionError(e);
            }

            @Override
            public void onRejection(Exception e) {
                rejection.set(e);
            }

            @Override
            public void onAfter() {
                afters.incrementAndGet();
            }
        });
        AbstractRunnable wrapper = (AbstractRunnable) submitted.get();
        wrapper.onRejection(new IllegalArgumentException("rejected"));
        wrapper.onAfter();
        assertThat(rejection.get(), instanceOf(IllegalArgumentException.class));
        assertThat("the task's own after hook runs once on a rejection", afters.get(), equalTo(1));
    }

    /**
     * The thread that completes the last reference of an exchange reads the total. A callback that completed an earlier reference is
     * still running on another thread, inside its measurement, and its time must be in the total by then.
     */
    public void testCheckpointingListenersAddTheTimeUsedSoFar() {
        assumeTrue("needs thread CPU time", Constants.WINDOWS == false && ThreadCpuTimer.currentNanos() >= 0);
        BidirectionalBatchExchangeBase side = side(r -> {});
        long[] seenByTheNextThread = new long[2];
        long[] seenOnFailure = new long[1];
        ActionListener<Void> released = ActionListener.running(() -> seenByTheNextThread[1] = side.cpuTracker.cpuNanos());
        ActionListener<Void> plain = ActionListener.running(() -> seenByTheNextThread[0] = side.cpuTracker.cpuNanos());
        side.cpuTracker.meteredCpu(() -> {
            long x = 0;
            for (int i = 0; i < 20_000_000; i++) {
                x += i % 7;
            }
            assertThat(x, greaterThan(0L));
            plain.onResponse(null);
            side.checkpointing(released).onResponse(null);
        });
        assertThat("without a checkpoint the open measurement has added nothing", seenByTheNextThread[0], equalTo(0L));
        assertThat("with it, the time used so far is in the total", seenByTheNextThread[1], greaterThan(0L));

        // A failure releases the reference too
        BidirectionalBatchExchangeBase failing = side(r -> {});
        failing.cpuTracker.meteredCpu(() -> {
            long x = 0;
            for (int i = 0; i < 20_000_000; i++) {
                x += i % 7;
            }
            assertThat(x, greaterThan(0L));
            failing.checkpointing(
                ActionListener.wrap(r -> fail("expected a failure"), e -> seenOnFailure[0] = failing.cpuTracker.cpuNanos())
            ).onFailure(new IllegalStateException("failed"));
        });
        assertThat("a failure checkpoints too", seenOnFailure[0], greaterThan(0L));
    }

    public void testAbstractRunnablesAreCounted() {
        assumeTrue("needs thread CPU time", Constants.WINDOWS == false && ThreadCpuTimer.currentNanos() >= 0);
        AtomicReference<Runnable> submitted = new AtomicReference<>();
        BidirectionalBatchExchangeBase side = side(submitted::set);
        long[] sink = new long[1];
        side.meteredExecutor().execute(new AbstractRunnable() {
            @Override
            protected void doRun() {
                long x = 0;
                for (int i = 0; i < 20_000_000; i++) {
                    x += i % 7;
                }
                sink[0] = x;
            }

            @Override
            public void onFailure(Exception e) {
                throw new AssertionError(e);
            }
        });
        submitted.get().run();
        assertThat(sink[0], greaterThan(0L));
        assertThat("the CPU time of the task is in the tracker of the side", side.cpuTracker.cpuNanos(), greaterThan(0L));
    }

    public void testPlainRunnablesRunAndAreCounted() {
        assumeTrue("needs thread CPU time", Constants.WINDOWS == false && ThreadCpuTimer.currentNanos() >= 0);
        AtomicReference<Runnable> submitted = new AtomicReference<>();
        BidirectionalBatchExchangeBase side = side(submitted::set);
        long[] sink = new long[1];
        side.meteredExecutor().execute(() -> {
            long x = 0;
            for (int i = 0; i < 20_000_000; i++) {
                x += i % 7;
            }
            sink[0] = x;
        });
        assertThat("nothing runs before the pool takes the task", side.cpuTracker.cpuNanos(), equalTo(0L));
        submitted.get().run();
        assertThat(sink[0], greaterThan(0L));
        assertThat("the CPU time of the task is in the tracker of the side", side.cpuTracker.cpuNanos(), greaterThan(0L));
    }
}
