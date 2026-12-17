/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.rest;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;

import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;

/**
 * Covers a client that disconnects before the provider responds: the transport action has already started the stream and registered
 * a task for it, so the listener must cancel the stream rather than drop it, or the task is never unregistered.
 */
public class ServerSentEventsRestActionListenerClosedChannelTests extends ESTestCase {

    public void testStreamIsCancelledWhenChannelClosedBeforeResponse() {
        var channel = new FakeRestChannel(requestWithClosedHttpChannel(), randomBoolean());
        var publisher = new RecordingPublisher();
        // the results are not read by the listener on this path
        InferenceServiceResults results = mock();

        new ServerSentEventsRestActionListener(channel, new SetOnce<>()).onResponse(new InferenceAction.Response(results, publisher));

        assertThat(publisher.subscribeCount.get(), equalTo(1));
        assertThat(publisher.cancelCount.get(), equalTo(1));
        assertThat(publisher.requestCount.get(), equalTo(0));
        assertThat(channel.errors().get(), equalTo(1));
    }

    private RestRequest requestWithClosedHttpChannel() {
        var closedChannel = new FakeRestRequest.FakeHttpChannel(null) {
            @Override
            public boolean isOpen() {
                return false;
            }
        };
        var httpRequest = new FakeRestRequest.Builder(xContentRegistry()).build().getHttpRequest();
        return RestRequest.request(XContentParserConfiguration.EMPTY, httpRequest, closedChannel);
    }

    private static class RecordingPublisher implements Flow.Publisher<InferenceServiceResults.Result> {
        private final AtomicInteger subscribeCount = new AtomicInteger();
        private final AtomicInteger requestCount = new AtomicInteger();
        private final AtomicInteger cancelCount = new AtomicInteger();

        @Override
        public void subscribe(Flow.Subscriber<? super InferenceServiceResults.Result> subscriber) {
            subscribeCount.incrementAndGet();
            subscriber.onSubscribe(new Flow.Subscription() {
                @Override
                public void request(long n) {
                    requestCount.incrementAndGet();
                }

                @Override
                public void cancel() {
                    cancelCount.incrementAndGet();
                }
            });
        }
    }
}
