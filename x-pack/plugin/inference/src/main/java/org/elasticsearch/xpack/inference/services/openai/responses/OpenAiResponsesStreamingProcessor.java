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
import org.elasticsearch.xpack.core.inference.results.UnifiedChatCompletionException;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionChunkResponse;
import org.elasticsearch.xpack.inference.common.DelegatingProcessor;
import org.elasticsearch.xpack.inference.external.response.streaming.ServerSentEvent;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Turns the server-sent events of a streaming Responses API call into unified chat completion chunks, using
 * {@link OpenAiResponsesStreamState} for the translation.
 * <p>
 * The stream ends at its terminal event or its first failure, and nothing after that is read, so a connection that
 * drops or stalls after {@code response.completed} does not turn a finished response into an error.
 * <p>
 * The streaming pipeline answers each client request with one signal: the REST layer writes one chunk per request, and
 * {@link StreamingUnifiedChatCompletionResults} hands out the chunks of one read one request at a time, dropping the
 * rest if an error arrives first. So when the end shares a read with chunks, the chunks go first and the end waits for
 * the client's next request.
 */
public class OpenAiResponsesStreamingProcessor extends DelegatingProcessor<
    Deque<ServerSentEvent>,
    StreamingUnifiedChatCompletionResults.Results> {

    private static final Logger logger = LogManager.getLogger(OpenAiResponsesStreamingProcessor.class);

    private final String inferenceEntityId;
    private final OpenAiResponsesStreamState state;
    /** How the stream ends on the client's next request, set when the end shared a read with chunks. */
    private final AtomicReference<Runnable> pendingEnd = new AtomicReference<>();

    /**
     * @param inferenceEntityId the endpoint, for error messages
     * @param format            the {@code format} label for reasoning details
     * @param exclude           whether the caller excluded reasoning text from the response
     */
    public OpenAiResponsesStreamingProcessor(String inferenceEntityId, String format, boolean exclude) {
        this.inferenceEntityId = inferenceEntityId;
        this.state = new OpenAiResponsesStreamState(format, exclude);
    }

    @Override
    protected void next(Deque<ServerSentEvent> item) {
        var results = new ArrayDeque<ChatCompletionChunkResponse>();
        for (var event : item) {
            if (event.hasData() == false) {
                continue;
            }
            try {
                results.addAll(state.process(XContentHelper.convertToMap(JsonXContent.jsonXContent, event.data(), false)));
            } catch (OpenAiResponsesOutput.ResponsesFailure e) {
                endAfter(results, () -> super.onError(e.toException(inferenceEntityId)));
                return;
            } catch (Exception e) {
                logger.warn("Failed to parse event from inference provider: {}", event);
                endAfter(results, () -> super.onError(UnifiedChatCompletionException.fromThrowable(e)));
                return;
            }
            if (state.isTerminal()) {
                endAfter(results, super::onComplete);
                return;
            }
        }

        if (results.isEmpty()) {
            upstream().request(1);
        } else {
            downstream().onNext(new StreamingUnifiedChatCompletionResults.Results(results));
        }
    }

    /**
     * Stops reading and ends the stream with {@code end}, after the chunks translated from the same read.
     */
    private void endAfter(Deque<ChatCompletionChunkResponse> results, Runnable end) {
        upstream().cancel();
        if (results.isEmpty()) {
            end.run();
        } else {
            pendingEnd.set(end);
            downstream().onNext(new StreamingUnifiedChatCompletionResults.Results(results));
        }
    }

    private boolean runPendingEnd() {
        var end = pendingEnd.getAndSet(null);
        if (end == null) {
            return false;
        }
        end.run();
        return true;
    }

    @Override
    protected void upstreamRequest(long n) {
        if (runPendingEnd() == false) {
            super.upstreamRequest(n);
        }
    }

    /**
     * An upstream error after the stream has ended, such as a dropped connection, changes nothing.
     */
    @Override
    public void onError(Throwable throwable) {
        if (state.isTerminal() == false && pendingEnd.get() == null) {
            super.onError(throwable);
        }
    }

    @Override
    public void onComplete() {
        if (runPendingEnd()) {
            return;
        }
        try {
            state.onStreamEnd();
        } catch (OpenAiResponsesOutput.ResponsesFailure e) {
            super.onError(e.toException(inferenceEntityId));
            return;
        }
        super.onComplete();
    }
}
