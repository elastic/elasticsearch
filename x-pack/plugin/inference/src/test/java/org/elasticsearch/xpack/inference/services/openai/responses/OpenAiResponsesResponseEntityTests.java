/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.inference.completion.ReasoningDetail;
import org.elasticsearch.test.ESTestCase;

import java.nio.charset.StandardCharsets;

import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class OpenAiResponsesResponseEntityTests extends ESTestCase {

    private static final String FORMAT = "openai-responses-reasoning-v1";

    public void testToolCallResponseWithReasoning() throws Exception {
        var response = OpenAiResponsesResponseEntity.convertResponse(bytes("""
            {
              "id": "resp_1",
              "model": "gpt-6",
              "status": "completed",
              "output": [
                {"type": "reasoning", "id": "rs_1", "summary": [{"type": "summary_text", "text": "Plan"}],
                 "encrypted_content": "blob"},
                {"type": "message", "id": "msg_1", "role": "assistant",
                 "content": [{"type": "output_text", "text": "Checking", "annotations": []}]},
                {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "get_weather",
                 "arguments": "{\\"city\\":\\"Paris\\"}"}
              ],
              "usage": {"input_tokens": 10, "output_tokens": 5, "total_tokens": 15,
                        "input_tokens_details": {"cached_tokens": 0}, "output_tokens_details": {"reasoning_tokens": 3}}
            }
            """), FORMAT, false);

        assertThat(response.id(), is("resp_1"));
        assertThat(response.object(), is("chat.completion"));
        var choice = response.choices().get(0);
        assertThat(choice.finishReason(), is("tool_calls"));
        var message = choice.message();
        assertThat(message.role(), is("assistant"));
        assertThat(message.content(), is("Checking"));
        assertThat(message.reasoning(), is("Plan"));
        assertThat(message.reasoningDetails(), hasSize(2));
        assertThat(message.reasoningDetails().get(1), instanceOf(ReasoningDetail.EncryptedReasoningDetail.class));
        assertThat(message.reasoningDetails().get(1).format(), is(FORMAT));
        assertThat(message.toolCalls(), hasSize(1));
        assertThat(message.toolCalls().get(0).id(), is("call_1"));
        assertThat(message.toolCalls().get(0).function().arguments(), is("{\"city\":\"Paris\"}"));
        assertThat(response.usage().promptTokens(), is(10));
        assertThat(response.usage().promptTokensDetails(), nullValue());
        assertThat(response.usage().completionTokenDetails().reasoningTokens(), is(3));
    }

    public void testExcludeDropsReasoningText() throws Exception {
        var response = OpenAiResponsesResponseEntity.convertResponse(bytes("""
            {"id": "resp_1", "status": "completed", "output": [
              {"type": "reasoning", "id": "rs_1", "summary": [{"type": "summary_text", "text": "Plan"}], "encrypted_content": "blob"},
              {"type": "message", "id": "msg_1", "content": [{"type": "output_text", "text": "Hi"}]}
            ]}
            """), FORMAT, true);
        var message = response.choices().get(0).message();
        assertThat(message.reasoning(), nullValue());
        assertThat(message.reasoningDetails(), hasSize(1));
        assertThat(response.choices().get(0).finishReason(), is("stop"));
    }

    public void testFailedResponseThrows() {
        var failure = expectThrows(
            OpenAiResponsesOutput.ResponsesFailure.class,
            () -> OpenAiResponsesResponseEntity.convertResponse(bytes("""
                {"id": "resp_1", "status": "failed", "error": {"code": "server_error", "message": "boom"}, "output": []}
                """), FORMAT, false)
        );
        assertThat(failure.getMessage(), is("boom"));
    }

    public void testContentFilter() throws Exception {
        var response = OpenAiResponsesResponseEntity.convertResponse(bytes("""
            {"id": "resp_1", "status": "incomplete", "incomplete_details": {"reason": "content_filter"},
             "output": [{"type": "message", "id": "msg_1", "content": [{"type": "refusal", "refusal": "No"}]}]}
            """), FORMAT, false);
        assertThat(response.choices().get(0).finishReason(), is("content_filter"));
        assertThat(response.choices().get(0).message().refusal(), is("No"));
    }

    private static byte[] bytes(String json) {
        return json.getBytes(StandardCharsets.UTF_8);
    }
}
