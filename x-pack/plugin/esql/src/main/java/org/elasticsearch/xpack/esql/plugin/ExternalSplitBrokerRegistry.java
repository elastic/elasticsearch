/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportChannel;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Registry of active {@link ExternalSplitBroker} instances on the coordinator, keyed by
 * {@code sessionId}. Missing brokers always fail closed on pull RPCs.
 */
final class ExternalSplitBrokerRegistry {

    private final ConcurrentMap<String, ExternalSplitBroker> brokers = new ConcurrentHashMap<>();

    void register(String sessionId, ExternalSplitBroker broker) {
        ExternalSplitBroker previous = brokers.putIfAbsent(sessionId, broker);
        if (previous != null) {
            assert false : "duplicate broker registration for session [" + sessionId + "]";
            throw new IllegalStateException("duplicate broker registration for session [" + sessionId + "]");
        }
    }

    boolean remove(String sessionId, ExternalSplitBroker broker) {
        return brokers.remove(sessionId, broker);
    }

    void handleRequest(NextExternalSplitsRequest request, TransportChannel channel, Task task) {
        ExternalSplitBroker broker = brokers.get(request.sessionId());
        if (broker == null) {
            channel.sendResponse(new IllegalStateException("external split broker not found for session [" + request.sessionId() + "]"));
            return;
        }
        String pullerNodeId = task != null && task.getParentTaskId() != null && task.getParentTaskId().isSet()
            ? task.getParentTaskId().getNodeId()
            : null;
        broker.nextSplits(
            request.maxSplits(),
            pullerNodeId,
            request.topKBound(),
            task instanceof CancellableTask ct ? ct : null,
            new ChannelActionListener<>(channel)
        );
    }
}
