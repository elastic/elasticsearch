/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.inference.results.StreamingUnifiedChatCompletionResults;
import org.elasticsearch.xpack.inference.external.response.streaming.ServerSentEvent;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Flow;

import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Drives the processor with a recording upstream subscription and downstream subscriber, standing in for the HTTP
 * publisher and the REST response, to check how the stream ends.
 */
public class OpenAiResponsesStreamingProcessorTests extends ESTestCase {

    private static final String FORMAT = "openai-responses-reasoning-v1";

    private static final String TEXT_DELTA = """
        {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"Hi"}""";
    private static final String COMPLETED = """
        {"type":"response.completed","response":{"id":"resp_1","model":"gpt-6","status":"completed"}}""";
    private static final String ERROR = """
        {"type":"error","code":"server_error","message":"boom"}""";

    public void testConnectionDropAfterCompletedEndsCleanly() {
        var harness = new Harness();
        harness.processor.onNext(events(TEXT_DELTA, COMPLETED));

        assertThat(harness.upstream.cancelled, is(true));
        assertThat(harness.downstream.items, hasSize(1));

        // A connection that drops after the terminal event must not turn the finished response into an error.
        harness.processor.onError(new IOException("connection reset"));
        harness.downstream.subscription.request(1);

        assertThat(harness.downstream.error, nullValue());
        assertThat(harness.downstream.completed, is(true));
    }

    public void testEventsAfterCompletedAreNotRead() {
        var harness = new Harness();
        harness.processor.onNext(events(TEXT_DELTA, COMPLETED, ERROR));
        harness.downstream.subscription.request(1);

        assertThat(harness.downstream.error, nullValue());
        assertThat(harness.downstream.completed, is(true));
    }

    public void testStreamEndingBeforeCompletedFails() {
        var harness = new Harness();
        harness.processor.onNext(events(TEXT_DELTA));
        harness.processor.onComplete();

        assertThat(harness.upstream.cancelled, is(false));
        assertThat(harness.downstream.error, notNullValue());
        assertThat(harness.downstream.completed, is(false));
    }

    private static Deque<ServerSentEvent> events(String... data) {
        var events = new ArrayDeque<ServerSentEvent>();
        for (var event : data) {
            events.offer(new ServerSentEvent(event));
        }
        return events;
    }

    private static final class Harness {
        private final OpenAiResponsesStreamingProcessor processor = new OpenAiResponsesStreamingProcessor(
            (message, cause) -> new ElasticsearchStatusException(message, RestStatus.BAD_GATEWAY, cause),
            FORMAT,
            false
        );
        private final RecordingSubscription upstream = new RecordingSubscription();
        private final RecordingSubscriber downstream = new RecordingSubscriber();

        private Harness() {
            processor.onSubscribe(upstream);
            processor.subscribe(downstream);
        }
    }

    private static final class RecordingSubscription implements Flow.Subscription {
        private boolean cancelled;

        @Override
        public void request(long n) {}

        @Override
        public void cancel() {
            cancelled = true;
        }
    }

    private static final class RecordingSubscriber implements Flow.Subscriber<StreamingUnifiedChatCompletionResults.Results> {
        private final List<StreamingUnifiedChatCompletionResults.Results> items = new ArrayList<>();
        private Flow.Subscription subscription;
        private Throwable error;
        private boolean completed;

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
        }

        @Override
        public void onNext(StreamingUnifiedChatCompletionResults.Results item) {
            items.add(item);
        }

        @Override
        public void onError(Throwable throwable) {
            error = throwable;
        }

        @Override
        public void onComplete() {
            completed = true;
        }
    }
}
