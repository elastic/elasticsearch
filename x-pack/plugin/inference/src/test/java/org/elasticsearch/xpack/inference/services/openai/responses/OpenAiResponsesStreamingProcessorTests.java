/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.inference.results.StreamingUnifiedChatCompletionResults;
import org.elasticsearch.xpack.core.inference.results.UnifiedChatCompletionException;
import org.elasticsearch.xpack.inference.external.response.streaming.ServerSentEvent;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Flow;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

/**
 * Checks how the stream ends. The processor is wired as in production, behind
 * {@link StreamingUnifiedChatCompletionResults}, with a recording upstream subscription standing in for the HTTP
 * response and a recording subscriber standing in for the REST layer, which asks for one chunk at a time.
 */
public class OpenAiResponsesStreamingProcessorTests extends ESTestCase {

    private static final String FORMAT = "openai-responses-reasoning-v1";

    private static final String TEXT_DELTA = """
        {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"Hi"}""";
    private static final String COMPLETED = """
        {"type":"response.completed","response":{"id":"resp_1","model":"gpt-6","status":"completed",
        "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}""";
    private static final String ERROR = """
        {"type":"error","code":"server_error","message":"boom"}""";

    public void testTerminalEventSendsItsChunksThenCompletes() {
        var harness = new Harness();
        harness.request();
        harness.processor.onNext(events(TEXT_DELTA, COMPLETED));

        // The delta, the finish reason and the usage arrive in one read, and are handed out one request at a time.
        assertThat(harness.upstream.cancelled, is(true));
        assertThat(harness.downstream.chunks, hasSize(1));
        harness.request();
        harness.request();
        assertThat(harness.downstream.chunks, hasSize(3));
        assertThat(harness.downstream.completed, is(false));

        harness.request();
        assertThat(harness.downstream.completed, is(true));
        assertThat(harness.downstream.error, nullValue());
    }

    public void testFailureAloneEndsWithoutAnotherRequest() {
        var harness = new Harness();
        harness.request();
        harness.processor.onNext(events(TEXT_DELTA));
        harness.request();
        harness.processor.onNext(events("""
            {"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"boom"}}}"""));

        assertThat(harness.downstream.chunks, hasSize(1));
        assertThat(harness.downstream.error, instanceOf(UnifiedChatCompletionException.class));
        assertThat(harness.upstream.cancelled, is(true));
    }

    public void testConnectionDropAfterCompletedEndsCleanly() {
        var harness = new Harness();
        harness.request();
        harness.processor.onNext(events(TEXT_DELTA, COMPLETED));

        // A connection that drops after the terminal event must not turn the finished response into an error.
        harness.processor.onError(new IOException("connection reset"));
        harness.request();
        harness.request();
        harness.request();

        assertThat(harness.downstream.chunks, hasSize(3));
        assertThat(harness.downstream.error, nullValue());
        assertThat(harness.downstream.completed, is(true));
    }

    public void testEventsAfterCompletedAreNotRead() {
        var harness = new Harness();
        harness.request();
        harness.processor.onNext(events(TEXT_DELTA, COMPLETED, ERROR));
        harness.request();
        harness.request();
        harness.request();

        assertThat(harness.downstream.error, nullValue());
        assertThat(harness.downstream.completed, is(true));
    }

    public void testFailureWaitsForTheChunksFromTheSameRead() {
        var harness = new Harness();
        harness.request();
        harness.processor.onNext(events(TEXT_DELTA, ERROR));

        assertThat(harness.upstream.cancelled, is(true));
        assertThat(harness.downstream.chunks, hasSize(1));
        assertThat(harness.downstream.error, nullValue());

        harness.request();
        assertThat(harness.downstream.error.getMessage(), containsString("Error message: [boom]"));
        assertThat(harness.downstream.completed, is(false));
    }

    public void testStreamEndingBeforeCompletedFails() {
        var harness = new Harness();
        harness.request();
        harness.processor.onNext(events(TEXT_DELTA));
        harness.request();
        harness.processor.onComplete();

        assertThat(harness.upstream.cancelled, is(false));
        assertThat(harness.downstream.error.getMessage(), containsString("stream ended before"));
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
        private final OpenAiResponsesStreamingProcessor processor = new OpenAiResponsesStreamingProcessor("an_endpoint", FORMAT, false);
        private final RecordingSubscription upstream = new RecordingSubscription();
        private final RecordingSubscriber downstream = new RecordingSubscriber();

        private Harness() {
            processor.onSubscribe(upstream);
            new StreamingUnifiedChatCompletionResults(processor).publisher().subscribe(downstream);
        }

        private void request() {
            downstream.subscription.request(1);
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
        private final List<StreamingUnifiedChatCompletionResults.Results> chunks = new ArrayList<>();
        private Flow.Subscription subscription;
        private Throwable error;
        private boolean completed;

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
        }

        @Override
        public void onNext(StreamingUnifiedChatCompletionResults.Results item) {
            chunks.add(item);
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
