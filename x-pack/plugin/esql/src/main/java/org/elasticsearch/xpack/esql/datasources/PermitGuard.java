/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Enforces once-only permit release and once-only terminal listener delivery per async read,
 * releasing the permit first so callback throws or inline retries cannot leak or double-release,
 * and closing any late {@link Releasable} arriving after a terminal signal.
 */
final class PermitGuard {

    private static final Logger logger = LogManager.getLogger(PermitGuard.class);

    private final Runnable releaser;
    private final AtomicBoolean permitReleased = new AtomicBoolean();
    private final AtomicBoolean terminal = new AtomicBoolean();

    PermitGuard(Runnable releaser) {
        this.releaser = releaser;
    }

    void releaseOnce() {
        if (permitReleased.compareAndSet(false, true)) {
            releaser.run();
        }
    }

    boolean isTerminal() {
        return terminal.get();
    }

    static <T> ActionListener<T> runAfter(ActionListener<T> listener, Runnable after) {
        return new ActionListener<>() {
            @Override
            public void onResponse(T result) {
                try {
                    listener.onResponse(result);
                } finally {
                    after.run();
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    listener.onFailure(e);
                } finally {
                    after.run();
                }
            }
        };
    }

    <T> void complete(ActionListener<T> listener, T result) {
        releaseOnce();
        if (terminal.compareAndSet(false, true) == false) {
            if (result instanceof Releasable releasable) {
                try {
                    releasable.close();
                } catch (Exception e) {
                    logger.warn("failed to close late async read buffer after terminal completion", e);
                }
            }
            return;
        }
        // Do not catch/close result here: the leaf owns closing on a failed handoff.
        listener.onResponse(result);
    }

    void fail(ActionListener<?> listener, Exception e) {
        releaseOnce();
        if (terminal.compareAndSet(false, true)) {
            listener.onFailure(e);
            return;
        }
        logger.warn("async read failed after terminal completion", e);
    }

    void failWithoutPermit(ActionListener<?> listener, Exception e) {
        if (terminal.compareAndSet(false, true)) {
            listener.onFailure(e);
        }
    }

    void finishSyncStartFailure(ActionListener<?> listener, Exception e) {
        releaseOnce();
        if (terminal.compareAndSet(false, true)) {
            listener.onFailure(e);
            return;
        }
        throw ExceptionsHelper.convertToRuntime(e);
    }

    void finishSubscriberStartFailure(ActionListener<?> listener, Exception e) {
        releaseOnce();
        if (terminal.compareAndSet(false, true)) {
            listener.onFailure(e);
            return;
        }
        logger.warn("async read callback threw after terminal completion", e);
    }
}
