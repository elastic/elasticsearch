/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.xpack.core.inference.results.StreamingUnifiedChatCompletionResults;
import org.elasticsearch.xpack.inference.external.http.HttpResult;
import org.elasticsearch.xpack.inference.external.request.OutboundRequest;
import org.elasticsearch.xpack.inference.external.response.streaming.ServerSentEventParser;
import org.elasticsearch.xpack.inference.external.response.streaming.ServerSentEventProcessor;
import org.elasticsearch.xpack.inference.services.openai.OpenAiUnifiedChatCompletionResponseHandler;

import java.util.Objects;
import java.util.concurrent.Flow;

/**
 * Handles OpenAI Responses API results for unified chat completion. Error responses have the same shape as on Chat
 * Completions, so error handling, including the retry rules, is inherited.
 * <p>
 * A response that reports a failure in a successful HTTP result, or output that cannot be used, becomes a unified chat
 * completion error. A rejected replay of encrypted reasoning arrives as an HTTP 400 and is not retried: the caller owns
 * the conversation and must drop the incompatible reasoning.
 */
public class OpenAiResponsesResponseHandler extends OpenAiUnifiedChatCompletionResponseHandler {

    private final String format;
    private final boolean exclude;

    /**
     * @param requestType a description of the request for error messages
     * @param format      the {@code format} label for reasoning details
     * @param exclude     whether the caller excluded reasoning text from the response
     */
    public OpenAiResponsesResponseHandler(String requestType, String format, boolean exclude) {
        super(requestType, (request, result) -> parse(request, result, format, exclude));
        this.format = Objects.requireNonNull(format);
        this.exclude = exclude;
    }

    private static InferenceServiceResults parse(OutboundRequest request, HttpResult result, String format, boolean exclude) {
        try {
            return OpenAiResponsesResponseEntity.fromResponse(result.body(), format, exclude);
        } catch (OpenAiResponsesOutput.ResponsesFailure e) {
            throw buildMidStreamError(request.getInferenceEntityId(), e.toErrorJson(), null);
        }
    }

    @Override
    public InferenceServiceResults parseResult(OutboundRequest outboundRequest, Flow.Publisher<HttpResult> flow) {
        var serverSentEventProcessor = new ServerSentEventProcessor(new ServerSentEventParser());
        var processor = new OpenAiResponsesStreamingProcessor(
            (message, e) -> buildMidStreamError(outboundRequest.getInferenceEntityId(), message, e),
            format,
            exclude
        );
        flow.subscribe(serverSentEventProcessor);
        serverSentEventProcessor.subscribe(processor);
        return new StreamingUnifiedChatCompletionResults(processor);
    }
}
