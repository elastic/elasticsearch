/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.util;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;

import java.util.function.Function;

/**
 * Runs {@link SubscribableListener} chains without losing response headers, such as {@code Warning}.
 */
public final class ListenerChains {

    private ListenerChains() {}

    /**
     * Builds the whole chain with {@code wiring}, attaches {@code listener} to its end, and only then starts it with {@code input}.
     * <p>
     * A step added to a {@link SubscribableListener} that is already complete runs on the thread that adds it, not on the
     * thread that completed the step before it. Response headers live on the completing thread, so a step that completes
     * on another thread while the chain is still being built would drop them. Starting only once everything is attached
     * means each step, and {@code listener}, runs on the thread that completed the step before it.
     */
    public static <T, R> void runChain(
        T input,
        Function<SubscribableListener<T>, SubscribableListener<R>> wiring,
        ActionListener<R> listener
    ) {
        SubscribableListener<T> start = new SubscribableListener<>();
        wiring.apply(start).addListener(listener);
        start.onResponse(input);
    }
}
