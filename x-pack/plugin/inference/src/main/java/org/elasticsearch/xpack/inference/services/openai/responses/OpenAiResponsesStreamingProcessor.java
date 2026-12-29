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
            try {
                var map = XContentHelper.convertToMap(JsonXContent.jsonXContent, event.data(), false);
                results.addAll(state.process(map));
            } catch (OpenAiResponsesOutput.ResponsesFailure e) {
                throw errorParser.apply(e.toErrorJson(), null);
            } catch (Exception e) {
                logger.warn("Failed to parse event from inference provider: {}", event);
                throw errorParser.apply(event.data(), e);
            }
        }

        if (results.isEmpty()) {
            upstream().request(1);
        } else {
            downstream().onNext(new StreamingUnifiedChatCompletionResults.Results(results));
        }
    }

    @Override
    public void onComplete() {
        try {
            state.onStreamEnd();
        } catch (OpenAiResponsesOutput.ResponsesFailure e) {
            onError(errorParser.apply(e.toErrorJson(), null));
            return;
        }
        super.onComplete();
    }
}
