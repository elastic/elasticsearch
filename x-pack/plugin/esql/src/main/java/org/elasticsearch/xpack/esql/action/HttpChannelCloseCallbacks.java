/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.http.HttpChannel;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

final class HttpChannelCloseCallbacks {
    private static final Map<HttpChannel, HttpChannelCloseCallbacks> channels = new ConcurrentHashMap<>();

    private final AtomicBoolean listening = new AtomicBoolean();
    @Nullable
    private Set<Runnable> callbacks = new HashSet<>();

    private HttpChannelCloseCallbacks() {}

    static Releasable register(HttpChannel channel, Runnable callback) {
        HttpChannelCloseCallbacks closeCallbacks = channels.computeIfAbsent(channel, c -> new HttpChannelCloseCallbacks());
        if (closeCallbacks.add(callback) == false) {
            callback.run();
            return () -> {};
        }
        if (closeCallbacks.listening.compareAndSet(false, true)) {
            channel.addCloseListener(ActionListener.running(() -> closeCallbacks.onClose(channel)));
        }
        return () -> closeCallbacks.remove(callback);
    }

    static int callbackCount(HttpChannel channel) {
        HttpChannelCloseCallbacks closeCallbacks = channels.get(channel);
        return closeCallbacks == null ? 0 : closeCallbacks.size();
    }

    static boolean isTracked(HttpChannel channel) {
        return channels.containsKey(channel);
    }

    private synchronized boolean add(Runnable callback) {
        if (callbacks == null) {
            return false;
        }
        callbacks.add(callback);
        return true;
    }

    private synchronized void remove(Runnable callback) {
        if (callbacks != null) {
            callbacks.remove(callback);
        }
    }

    private synchronized int size() {
        return callbacks == null ? 0 : callbacks.size();
    }

    private synchronized Set<Runnable> drain() {
        Set<Runnable> drained = callbacks;
        callbacks = null;
        return drained;
    }

    private void onClose(HttpChannel channel) {
        channels.remove(channel, this);
        for (Runnable callback : drain()) {
            callback.run();
        }
    }
}
