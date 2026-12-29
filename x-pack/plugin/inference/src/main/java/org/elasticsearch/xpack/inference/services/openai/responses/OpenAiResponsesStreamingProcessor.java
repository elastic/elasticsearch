/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.inference.results.StreamingUnifiedChatCompletionResults;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionChunkResponse;
import org.elasticsearch.xpack.inference.common.DelegatingProcessor;
import org.elasticsearch.xpack.inference.external.response.streaming.ServerSentEvent;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

/**
 * Turns the server-sent events of a streaming Responses API call into unified chat completion chunks, using
 * {@link OpenAiResponsesStreamState} for the translation.
 */
public class OpenAiResponsesStreamingProcessor extends DelegatingProcessor<
    Deque<ServerSentEvent>,
    StreamingUnifiedChatCompletionResults.Results> {

    private static final Logger logger = LogManager.getLogger(OpenAiResponsesStreamingProcessor.class);

    private final BiFunction<String, Exception, Exception> errorParser;
    private final OpenAiResponsesStreamState state;
    private final AtomicReference<Exception> pendingFailure = new AtomicReference<>();

    /**
     * @param errorParser builds the exception for an error in the OpenAI error shape, with the cause if there is one
     * @param format      the {@code format} label for reasoning details
     * @param exclude     whether the caller excluded reasoning text from the response
     */
    public OpenAiResponsesStreamingProcessor(BiFunction<String, Exception, Exception> errorParser, String format, boolean exclude) {
        this.errorParser = errorParser;
        this.state = new OpenAiResponsesStreamState(format, exclude);
    }

    @Override
    protected void next(Deque<ServerSentEvent> item) throws Exception {
        var results = new ArrayDeque<ChatCompletionChunkResponse>();
        for (var event : item) {
            if (event.hasData() == false) {
                continue;
            }
            Exception failure;
            try {
                var map = XContentHelper.convertToMap(JsonXContent.jsonXContent, event.data(), false);
                results.addAll(state.process(map));
                if (state.isTerminal()) {
                    break;
                }
                continue;
            } catch (OpenAiResponsesOutput.ResponsesFailure e) {
                failure = errorParser.apply(e.toErrorJson(), null);
            } catch (Exception e) {
                logger.warn("Failed to parse event from inference provider: {}", event);
                failure = errorParser.apply(event.data(), e);
            }
            failAfter(results, failure);
            return;
        }

        if (state.isTerminal()) {
            finish(results);
        } else if (results.isEmpty()) {
            upstream().request(1);
        } else {
            downstream().onNext(new StreamingUnifiedChatCompletionResults.Results(results));
        }
    }

    /**
     * Ends the stream at its terminal event, as EIS does: nothing after {@code response.completed} or
     * {@code response.incomplete} is read, so a connection that drops or stalls afterwards does not turn a finished
     * response into an error. The last chunks are sent first, and the client's next demand completes the stream.
     */
    private void finish(Deque<ChatCompletionChunkResponse> results) {
        upstream().cancel();
        if (results.isEmpty()) {
            super.onComplete();
        } else if (isClosed.compareAndSet(false, true)) {
            downstream().onNext(new StreamingUnifiedChatCompletionResults.Results(results));
        }
    }

    /**
     * Ends the stream with {@code failure}, first sending the chunks already translated from the same read. Events arrive in
     * batches, so a failure event often shares a read with the deltas before it, and the client must still see those deltas.
     * With chunks to send, the failure waits for the client's next demand (or the end of the upstream stream): cancelling the
     * upstream first would let that demand complete the stream cleanly and lose the error.
     */
    private void failAfter(Deque<ChatCompletionChunkResponse> results, Exception failure) {
        if (results.isEmpty()) {
            upstream().cancel();
            onError(failure);
            return;
        }
        pendingFailure.set(failure);
        downstream().onNext(new StreamingUnifiedChatCompletionResults.Results(results));
    }

    /**
     * Sends the failure held by {@link #failAfter}, if any, and stops reading from the upstream.
     */
    private boolean sendPendingFailure() {
        var failure = pendingFailure.getAndSet(null);
        if (failure == null) {
            return false;
        }
        onError(failure);
        upstream().cancel();
        return true;
    }

    @Override
    protected void upstreamRequest(long n) {
        if (sendPendingFailure() == false) {
            super.upstreamRequest(n);
        }
    }

    @Override
    public void onComplete() {
        if (sendPendingFailure()) {
            return;
        }
        try {
            state.onStreamEnd();
        } catch (OpenAiResponsesOutput.ResponsesFailure e) {
            onError(errorParser.apply(e.toErrorJson(), null));
            return;
        }
        super.onComplete();
    }
}
