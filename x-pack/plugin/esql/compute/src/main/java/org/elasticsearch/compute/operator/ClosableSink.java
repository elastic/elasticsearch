/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.action.ActionListener;

/**
 * A sink whose downstream consumer can close it before the {@link Driver} finishes, for example when a client cancels a stream.
 * When that happens, the driver stops early and discards the output that did not reach the sink yet.
 */
public interface ClosableSink {
    /**
     * Adds a listener that completes once the downstream consumer closes this sink, or at once if it is already closed.
     * The listener can complete on any thread, so it must not block or do expensive work.
     */
    void addCompletionListener(ActionListener<Void> listener);
}
