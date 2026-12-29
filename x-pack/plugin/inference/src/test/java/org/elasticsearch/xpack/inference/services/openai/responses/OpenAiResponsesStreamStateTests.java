/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.inference.completion.ReasoningDetail;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionChunkResponse;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionMessageResponse;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionToolCallResponse;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class OpenAiResponsesStreamStateTests extends ESTestCase {

    private static final String FORMAT = "openai-responses-reasoning-v1";

    private static final String CREATED = """
        {"type":"response.created","response":{"id":"resp_1","model":"gpt-6","status":"in_progress"}}""";
    private static final String COMPLETED = """
        {"type":"response.completed","response":{"id":"resp_1","model":"gpt-6","status":"completed",
        "usage":{"input_tokens":100,"input_tokens_details":{"cached_tokens":40,"cache_write_tokens":10},
        "output_tokens":30,"output_tokens_details":{"reasoning_tokens":20},"total_tokens":130}}}""";

    public void testTextStream() throws Exception {
        var chunks = run(false, CREATED, """
            {"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_1","content":[]}}""", """
            {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"Hel"}""", """
            {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"lo"}""", """
            {"type":"response.output_text.done","item_id":"msg_1","output_index":0,"content_index":0,"text":"Hello"}""", """
            {"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_1",
            "content":[{"type":"output_text","text":"Hello"}]}}""", COMPLETED);

        assertThat(chunks, hasSize(4));
        assertThat(message(chunks.get(0)).role(), is("assistant"));
        assertThat(message(chunks.get(0)).content(), is("Hel"));
        assertThat(message(chunks.get(1)).role(), nullValue());
        assertThat(message(chunks.get(1)).content(), is("lo"));
        assertThat(chunks.get(2).choices().get(0).finishReason(), is("stop"));
        assertThat(chunks.get(0).id(), is("resp_1"));
        assertThat(chunks.get(0).model(), is("gpt-6"));
        assertThat(chunks.get(0).object(), is("chat.completion.chunk"));

        var usage = chunks.get(3).usage();
        assertThat(chunks.get(3).choices(), empty());
        assertThat(usage.promptTokens(), is(100));
        assertThat(usage.completionTokens(), is(30));
        assertThat(usage.totalTokens(), is(130));
        assertThat(usage.promptTokensDetails().cachedTokens(), is(40));
        assertThat(usage.promptTokensDetails().cacheWriteTokens(), is(10));
        assertThat(usage.completionTokenDetails().reasoningTokens(), is(20));
    }

    public void testParallelToolCallsWithReasoning() throws Exception {
        var chunks = run(
            false,
            CREATED,
            """
                {"type":"response.reasoning_summary_text.delta","item_id":"rs_1","output_index":0,"summary_index":0,"delta":"Plan"}""",
            """
                {"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_1",
                "summary":[{"type":"summary_text","text":"Plan"}],"encrypted_content":"blob"}}""",
            """
                {"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","id":"fc_1",
                "call_id":"call_1","name":"get_weather","arguments":""}}""",
            """
                {"type":"response.function_call_arguments.delta","output_index":1,"item_id":"fc_1","delta":"{\\"city\\":"}""",
            """
                {"type":"response.output_item.added","output_index":2,"item":{"type":"function_call","id":"fc_2",
                "call_id":"call_2","name":"get_time","arguments":""}}""",
            """
                {"type":"response.function_call_arguments.delta","output_index":1,"item_id":"fc_1","delta":"\\"Paris\\"}"}""",
            """
                {"type":"response.output_item.done","output_index":1,"item":{"type":"function_call","id":"fc_1",
                "call_id":"call_1","name":"get_weather","arguments":"{\\"city\\":\\"Paris\\"}"}}""",
            // The second call streams no deltas, so its arguments come from its done event.
            """
                {"type":"response.output_item.done","output_index":2,"item":{"type":"function_call","id":"fc_2",
                "call_id":"call_2","name":"get_time","arguments":"{}"}}""",
            COMPLETED
        );

        assertThat(message(chunks.get(0)).reasoning(), is("Plan"));

        List<ReasoningDetail> details = message(chunks.get(1)).reasoningDetails();
        assertThat(details, hasSize(2));
        assertThat(details.get(0), instanceOf(ReasoningDetail.SummaryReasoningDetail.class));
        assertThat(details.get(0).id(), is("rs_1"));
        assertThat(details.get(0).format(), is(FORMAT));
        assertThat(((ReasoningDetail.EncryptedReasoningDetail) details.get(1)).data(), is("blob"));
        // The summary already streamed, so the done event does not repeat it.
        assertThat(message(chunks.get(1)).reasoning(), nullValue());

        var toolCalls = new ArrayList<ChatCompletionToolCallResponse>();
        String finishReason = null;
        for (var chunk : chunks) {
            if (chunk.choices().isEmpty() == false) {
                var message = message(chunk);
                if (message.toolCalls() != null) {
                    toolCalls.addAll(message.toolCalls());
                }
                if (chunk.choices().get(0).finishReason() != null) {
                    finishReason = chunk.choices().get(0).finishReason();
                }
            }
        }
        assertThat(finishReason, is("tool_calls"));
        assertThat(toolCalls.get(0).index(), is(0));
        assertThat(toolCalls.get(0).id(), is("call_1"));
        assertThat(toolCalls.get(0).function().name(), is("get_weather"));
        assertThat(argumentsFor(toolCalls, 0), is("{\"city\":\"Paris\"}"));
        assertThat(argumentsFor(toolCalls, 1), is("{}"));
        assertThat(toolCalls.stream().filter(c -> c.index() == 1).findFirst().get().id(), is("call_2"));
    }

    public void testExcludeKeepsOnlyEncryptedReasoning() throws Exception {
        var chunks = run(true, CREATED, """
            {"type":"response.reasoning_summary_text.delta","item_id":"rs_1","output_index":0,"summary_index":0,"delta":"Plan"}""", """
            {"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_1",
            "summary":[{"type":"summary_text","text":"Plan"}],"encrypted_content":"blob"}}""", COMPLETED);
        var details = message(chunks.get(0)).reasoningDetails();
        assertThat(message(chunks.get(0)).reasoning(), nullValue());
        assertThat(details, hasSize(1));
        assertThat(details.get(0), instanceOf(ReasoningDetail.EncryptedReasoningDetail.class));
    }

    public void testIncompleteMaxOutputTokensIsLength() throws Exception {
        var chunks = run(false, CREATED, """
            {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"Hi"}""", """
            {"type":"response.incomplete","response":{"id":"resp_1","status":"incomplete",
            "incomplete_details":{"reason":"max_output_tokens"}}}""");
        assertThat(chunks.get(chunks.size() - 1).choices().get(0).finishReason(), is("length"));
    }

    public void testFailedResponseThrows() throws Exception {
        var state = new OpenAiResponsesStreamState(FORMAT, false);
        state.process(parse(CREATED));
        var failure = expectThrows(OpenAiResponsesOutput.ResponsesFailure.class, () -> state.process(parse("""
            {"type":"response.failed","response":{"id":"resp_1","status":"failed",
            "error":{"code":"server_error","message":"boom"}}}""")));
        assertThat(failure.code(), is("server_error"));
        assertThat(failure.getMessage(), is("boom"));
        // Nothing more is processed after a failure, and the end of the stream reports nothing new.
        assertThat(state.process(parse(COMPLETED)), empty());
        state.onStreamEnd();
    }

    public void testErrorEventThrows() {
        var state = new OpenAiResponsesStreamState(FORMAT, false);
        var failure = expectThrows(OpenAiResponsesOutput.ResponsesFailure.class, () -> state.process(parse("""
            {"type":"error","code":"rate_limit_exceeded","message":"slow down"}""")));
        assertThat(failure.code(), is("rate_limit_exceeded"));
        assertThat(
            failure.toException("an_endpoint").getMessage(),
            is("Received an error response for request from inference entity id [an_endpoint]. Error message: [slow down]")
        );
    }

    /**
     * The live API nests the error, unlike the API reference: this is what OpenAI sent when it could not download an image.
     */
    public void testNestedErrorEventThrows() {
        var state = new OpenAiResponsesStreamState(FORMAT, false);
        var failure = expectThrows(OpenAiResponsesOutput.ResponsesFailure.class, () -> state.process(parse("""
            {"type":"error","error":{"message":"Error while downloading file. Upstream status code: 404.",\
            "type":"invalid_request_error","param":"url","code":"invalid_value"}}""")));
        assertThat(failure.code(), is("invalid_value"));
        assertThat(failure.getMessage(), is("Error while downloading file. Upstream status code: 404."));
    }

    public void testTruncatedStreamThrows() throws Exception {
        var state = new OpenAiResponsesStreamState(FORMAT, false);
        state.process(parse(CREATED));
        state.process(parse("""
            {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"Hi"}"""));
        var failure = expectThrows(OpenAiResponsesOutput.ResponsesFailure.class, state::onStreamEnd);
        assertThat(failure.code(), is("stream_truncated"));
    }

    public void testKeepaliveAndUnknownEventsAreIgnored() throws Exception {
        var state = new OpenAiResponsesStreamState(FORMAT, false);
        assertThat(state.process(parse("{\"type\":\"keepalive\"}")), empty());
        assertThat(state.process(parse("{\"type\":\"response.some_future_event\"}")), empty());
    }

    public void testSecondMessageItemIsSeparated() throws Exception {
        var chunks = run(false, CREATED, """
            {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"First"}""", """
            {"type":"response.output_text.delta","item_id":"msg_2","output_index":1,"content_index":0,"delta":"Second"}""", COMPLETED);
        assertThat(message(chunks.get(1)).content(), is("\n\nSecond"));
    }

    public void testOnlyUnsupportedOutputFails() throws Exception {
        var state = new OpenAiResponsesStreamState(FORMAT, false);
        state.process(parse(CREATED));
        state.process(parse("""
            {"type":"response.output_item.done","output_index":0,"item":{"type":"web_search_call","id":"ws_1"}}"""));
        expectThrows(OpenAiResponsesOutput.ResponsesFailure.class, () -> state.process(parse(COMPLETED)));
    }

    private static String argumentsFor(List<ChatCompletionToolCallResponse> toolCalls, int index) {
        var arguments = new StringBuilder();
        for (var call : toolCalls) {
            if (call.index() == index && call.function() != null && call.function().arguments() != null) {
                arguments.append(call.function().arguments());
            }
        }
        return arguments.toString();
    }

    private static ChatCompletionMessageResponse message(ChatCompletionChunkResponse chunk) {
        assertThat(chunk.choices(), hasSize(1));
        return chunk.choices().get(0).message();
    }

    private static List<ChatCompletionChunkResponse> run(boolean exclude, String... events) throws Exception {
        var state = new OpenAiResponsesStreamState(FORMAT, exclude);
        var chunks = new ArrayList<ChatCompletionChunkResponse>();
        for (var event : events) {
            chunks.addAll(state.process(parse(event)));
        }
        state.onStreamEnd();
        assertThat(state.isTerminal(), is(true));
        return chunks;
    }

    private static Map<String, Object> parse(String json) {
        return XContentHelper.convertToMap(JsonXContent.jsonXContent, json.replace("\n", ""), false);
    }
}
