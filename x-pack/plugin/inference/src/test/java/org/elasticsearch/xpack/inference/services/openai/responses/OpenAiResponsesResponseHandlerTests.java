/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.apache.hc.core5.http.HttpResponse;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.inference.results.UnifiedChatCompletionException;
import org.elasticsearch.xpack.inference.external.http.HttpResult;
import org.elasticsearch.xpack.inference.external.http.retry.RetryException;
import org.elasticsearch.xpack.inference.external.request.OutboundRequest;

import java.nio.charset.StandardCharsets;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A failure that OpenAI reports inside a successful non-streaming response is the answer to that input, so retrying it
 * would repeat a billable request. Only {@code server_error}, the in-body equivalent of a 5xx, is retried.
 */
public class OpenAiResponsesResponseHandlerTests extends ESTestCase {

    private final OpenAiResponsesResponseHandler handler = new OpenAiResponsesResponseHandler(
        "test",
        "openai-responses-reasoning-v1",
        false
    );

    public void testFailedResponseIsNotRetried() {
        var exception = parseFailure("""
            {"id": "resp_1", "status": "failed", "error": {"code": "invalid_prompt", "message": "Invalid prompt"}, "output": []}
            """);
        assertThat(exception.shouldRetry(), is(false));
        assertThat(exception.getCause(), instanceOf(UnifiedChatCompletionException.class));
        assertThat(exception.getCause().getMessage(), containsString("Invalid prompt"));
    }

    public void testUnsupportedOnlyOutputIsNotRetried() {
        var exception = parseFailure("""
            {"id": "resp_1", "status": "completed", "output": [{"type": "web_search_call", "id": "ws_1", "status": "completed"}]}
            """);
        assertThat(exception.shouldRetry(), is(false));
        assertThat(exception.getCause().getMessage(), containsString("only unsupported items"));
    }

    public void testServerErrorIsRetried() {
        var exception = parseFailure("""
            {"id": "resp_1", "status": "failed", "error": {"code": "server_error", "message": "boom"}, "output": []}
            """);
        assertThat(exception.shouldRetry(), is(true));
    }

    public void testMalformedBodyIsRetried() {
        assertThat(parseFailure("{\"id\": ").shouldRetry(), is(true));
    }

    private RetryException parseFailure(String body) {
        var request = mock(OutboundRequest.class);
        when(request.getInferenceEntityId()).thenReturn("id");
        var response = mock(HttpResponse.class);
        when(response.getCode()).thenReturn(200);
        return expectThrows(
            RetryException.class,
            () -> handler.parseResult(request, new HttpResult(response, body.getBytes(StandardCharsets.UTF_8)))
        );
    }
}
