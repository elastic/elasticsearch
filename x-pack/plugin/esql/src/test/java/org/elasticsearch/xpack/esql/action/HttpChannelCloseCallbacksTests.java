/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.rest.FakeRestRequest;

import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;

public class HttpChannelCloseCallbacksTests extends ESTestCase {

    public void testReleasedCallbacksDoNotRunOnClose() {
        CountingHttpChannel channel = new CountingHttpChannel();
        AtomicInteger runs = new AtomicInteger();
        int registrations = between(2, 10);
        for (int i = 0; i < registrations; i++) {
            HttpChannelCloseCallbacks.register(channel, runs::incrementAndGet).close();
        }
        assertThat(HttpChannelCloseCallbacks.callbackCount(channel), equalTo(0));
        assertThat(channel.closeListeners.get(), equalTo(1));

        channel.close();

        assertThat(runs.get(), equalTo(0));
        assertFalse(HttpChannelCloseCallbacks.isTracked(channel));
    }

    public void testActiveCallbacksRunOnClose() {
        CountingHttpChannel channel = new CountingHttpChannel();
        AtomicInteger activeRuns = new AtomicInteger();
        AtomicInteger releasedRuns = new AtomicInteger();
        int active = between(1, 5);
        int released = between(1, 5);
        for (int i = 0; i < active; i++) {
            HttpChannelCloseCallbacks.register(channel, activeRuns::incrementAndGet);
        }
        for (int i = 0; i < released; i++) {
            HttpChannelCloseCallbacks.register(channel, releasedRuns::incrementAndGet).close();
        }
        assertThat(HttpChannelCloseCallbacks.callbackCount(channel), equalTo(active));
        assertThat(channel.closeListeners.get(), equalTo(1));

        channel.close();

        assertThat(activeRuns.get(), equalTo(active));
        assertThat(releasedRuns.get(), equalTo(0));
        assertFalse(HttpChannelCloseCallbacks.isTracked(channel));
    }

    public void testCallbackRunsOnce() {
        CountingHttpChannel channel = new CountingHttpChannel();
        AtomicInteger runs = new AtomicInteger();
        Releasable registration = HttpChannelCloseCallbacks.register(channel, runs::incrementAndGet);

        channel.close();
        registration.close();

        assertThat(runs.get(), equalTo(1));
        assertFalse(HttpChannelCloseCallbacks.isTracked(channel));
    }

    public void testRegisterOnAClosedChannelRunsAtOnce() {
        CountingHttpChannel channel = new CountingHttpChannel();
        channel.close();
        AtomicInteger runs = new AtomicInteger();

        HttpChannelCloseCallbacks.register(channel, runs::incrementAndGet).close();

        assertThat(runs.get(), equalTo(1));
        assertFalse(HttpChannelCloseCallbacks.isTracked(channel));
    }

    private static class CountingHttpChannel extends FakeRestRequest.FakeHttpChannel {
        private final AtomicInteger closeListeners = new AtomicInteger();

        CountingHttpChannel() {
            super(null);
        }

        @Override
        public void addCloseListener(ActionListener<Void> listener) {
            closeListeners.incrementAndGet();
            super.addCloseListener(listener);
        }
    }
}
