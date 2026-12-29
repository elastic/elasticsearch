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
import org.elasticsearch.xpack.inference.external.http.retry.RetryException;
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
 * completion error. Such a failure is the answer to this input, so it is not retried: retrying would repeat a billable
 * request that fails the same way. The exception is OpenAI's {@code server_error}, the in-body equivalent of the 5xx
 * responses that are already retried. A rejected replay of encrypted reasoning arrives as an HTTP 400 and is not retried
 * either: the caller owns the conversation and must drop the incompatible reasoning.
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

    static final String SERVER_ERROR_CODE = "server_error";

    private static InferenceServiceResults parse(OutboundRequest request, HttpResult result, String format, boolean exclude) {
        try {
            return OpenAiResponsesResponseEntity.convertResponse(result.body(), format, exclude);
        } catch (OpenAiResponsesOutput.ResponsesFailure e) {
            throw buildMidStreamError(request.getInferenceEntityId(), e.toErrorJson(), null);
        }
    }

    /**
     * Overrides the base handler, which retries every parse error, so that failures reported in the body are retried only
     * when OpenAI reports a {@code server_error}. Other parse errors, such as a malformed body, are retried as before.
     */
    @Override
    public InferenceServiceResults parseResult(OutboundRequest outboundRequest, HttpResult result) throws RetryException {
        try {
            return OpenAiResponsesResponseEntity.convertResponse(result.body(), format, exclude);
        } catch (OpenAiResponsesOutput.ResponsesFailure e) {
            throw new RetryException(
                SERVER_ERROR_CODE.equals(e.code()),
                buildMidStreamError(outboundRequest.getInferenceEntityId(), e.toErrorJson(), null)
            );
        } catch (Exception e) {
            throw new RetryException(true, e);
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
