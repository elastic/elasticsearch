/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.UnifiedCompletionRequestBody;
import org.elasticsearch.inference.completion.ContentObject;
import org.elasticsearch.inference.completion.ContentObjects;
import org.elasticsearch.inference.completion.ContentString;
import org.elasticsearch.inference.completion.Message;
import org.elasticsearch.inference.completion.Reasoning;
import org.elasticsearch.inference.completion.ReasoningDetail;
import org.elasticsearch.inference.completion.Tool;
import org.elasticsearch.inference.completion.ToolCall;
import org.elasticsearch.inference.completion.ToolChoice;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.inference.external.http.sender.UnifiedChatInput;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.inference.Utils.assertJsonEquals;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;

public class OpenAiResponsesRequestEntityTests extends ESTestCase {

    private static final String FORMAT = "openai-responses-reasoning-v1";

    public void testMinimalRequest() throws IOException {
        var json = serialize(request(List.of(userMessage("Hello")), null, null, null, null), true, null);
        assertJsonEquals(json, """
            {
                "model": "gpt-6",
                "input": [
                    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Hello"}]}
                ],
                "stream": true,
                "store": false,
                "include": ["reasoning.encrypted_content"]
            }
            """);
    }

    public void testSystemDeveloperAndSamplingFields() throws IOException {
        var body = new UnifiedCompletionRequestBody(
            List.of(
                new Message(new ContentString("Be brief"), "system", null, null),
                new Message(new ContentString("Use JSON"), "developer", null, null),
                userMessage("Hi")
            ),
            null,
            100L,
            null,
            0.5f,
            null,
            null,
            0.9f
        );
        var json = serialize(body, false, "a_user");
        assertJsonEquals(json, """
            {
                "model": "gpt-6",
                "input": [
                    {"type": "message", "role": "system", "content": [{"type": "input_text", "text": "Be brief"}]},
                    {"type": "message", "role": "developer", "content": [{"type": "input_text", "text": "Use JSON"}]},
                    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Hi"}]}
                ],
                "stream": false,
                "store": false,
                "include": ["reasoning.encrypted_content"],
                "max_output_tokens": 100,
                "temperature": 0.5,
                "top_p": 0.9,
                "user": "a_user"
            }
            """);
    }

    public void testToolsAreFlatAndNotStrictByDefault() throws IOException {
        var tools = List.of(
            new Tool("function", new Tool.FunctionField("Weather", "get_weather", Map.of("type", "object"), null)),
            new Tool("function", new Tool.FunctionField(null, "no_params", null, null)),
            new Tool("function", new Tool.FunctionField(null, "strict_tool", Map.of("type", "object"), true))
        );
        var json = serialize(request(List.of(userMessage("Hi")), tools, new ToolChoice.ToolChoiceString("auto"), null, null), true, null);
        assertJsonEquals(json, """
            {
                "model": "gpt-6",
                "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Hi"}]}],
                "stream": true,
                "store": false,
                "include": ["reasoning.encrypted_content"],
                "tools": [
                    {
                        "type": "function",
                        "name": "get_weather",
                        "description": "Weather",
                        "parameters": {"type": "object"},
                        "strict": false
                    },
                    {
                        "type": "function",
                        "name": "no_params",
                        "parameters": {"type": "object", "properties": {}, "required": [], "additionalProperties": false},
                        "strict": false
                    },
                    {
                        "type": "function",
                        "name": "strict_tool",
                        "parameters": {"type": "object"},
                        "strict": true
                    }
                ],
                "tool_choice": "auto"
            }
            """);
    }

    public void testNamedToolChoice() throws IOException {
        var tools = List.of(new Tool("function", new Tool.FunctionField(null, "get_weather", Map.of("type", "object"), null)));
        var choice = new ToolChoice.ToolChoiceObject("function", new ToolChoice.ToolChoiceObject.FunctionField("get_weather"));
        var json = serialize(request(List.of(userMessage("Hi")), tools, choice, null, null), true, null);
        assertThat(json, containsString("\"tool_choice\":{\"type\":\"function\",\"name\":\"get_weather\"}"));
    }

    public void testNamedToolChoiceMustBeOneOfTheTools() {
        var tools = List.of(new Tool("function", new Tool.FunctionField(null, "get_weather", Map.of("type", "object"), null)));
        var choice = new ToolChoice.ToolChoiceObject("function", new ToolChoice.ToolChoiceObject.FunctionField("get_wether"));
        var exception = expectThrows(
            ElasticsearchStatusException.class,
            () -> serialize(request(List.of(userMessage("Hi")), tools, choice, null, null), true, null)
        );
        assertThat(exception.status(), is(RestStatus.BAD_REQUEST));
        assertThat(exception.getMessage(), containsString("[tool_choice] function [get_wether] is not in [tools]"));
    }

    public void testToolChoiceTypeMustBeFunction() {
        var tools = List.of(new Tool("function", new Tool.FunctionField(null, "get_weather", Map.of("type", "object"), null)));
        var choice = new ToolChoice.ToolChoiceObject("bogus", new ToolChoice.ToolChoiceObject.FunctionField("get_weather"));
        var exception = expectThrows(
            ElasticsearchStatusException.class,
            () -> serialize(request(List.of(userMessage("Hi")), tools, choice, null, null), true, null)
        );
        assertThat(exception.status(), is(RestStatus.BAD_REQUEST));
        assertThat(exception.getMessage(), containsString("Unsupported [tool_choice.type] [bogus]"));
    }

    /**
     * Responses tries to make a tool strict when {@code strict} is omitted, which turns optional properties into
     * required ones. Chat Completions is not strict by default, so a schema keeps its meaning when an endpoint moves to
     * Responses only if an omitted {@code strict} is sent as {@code false} and the schema is passed through unchanged.
     */
    public void testOptionalPropertiesStayOptionalWhenStrictIsOmitted() throws IOException {
        var parameters = Map.<String, Object>of(
            "type",
            "object",
            "properties",
            Map.of("city", Map.of("type", "string"), "units", Map.of("type", "string", "enum", List.of("c", "f"))),
            "required",
            List.of("city")
        );
        var tools = List.of(new Tool("function", new Tool.FunctionField(null, "get_weather", parameters, null)));
        var json = serialize(request(List.of(userMessage("Hi")), tools, null, null, null), true, null);
        assertJsonEquals(json, """
            {
                "model": "gpt-6",
                "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Hi"}]}],
                "stream": true,
                "store": false,
                "include": ["reasoning.encrypted_content"],
                "tools": [
                    {
                        "type": "function",
                        "name": "get_weather",
                        "parameters": {
                            "type": "object",
                            "properties": {"city": {"type": "string"}, "units": {"type": "string", "enum": ["c", "f"]}},
                            "required": ["city"]
                        },
                        "strict": false
                    }
                ]
            }
            """);
    }

    public void testToolChoiceWithoutTools() throws IOException {
        var json = serialize(request(List.of(userMessage("Hi")), null, new ToolChoice.ToolChoiceString("none"), null, null), true, null);
        assertThat(json.contains("tool_choice"), is(false));

        var exception = expectThrows(
            ElasticsearchStatusException.class,
            () -> serialize(request(List.of(userMessage("Hi")), null, new ToolChoice.ToolChoiceString("required"), null, null), true, null)
        );
        assertThat(exception.status(), is(RestStatus.BAD_REQUEST));
    }

    public void testStopIsRejected() throws IOException {
        var body = new UnifiedCompletionRequestBody(List.of(userMessage("Hi")), null, null, List.of("END"), null, null, null, null);
        var exception = expectThrows(ElasticsearchStatusException.class, () -> serialize(body, true, null));
        assertThat(exception.status(), is(RestStatus.BAD_REQUEST));
        assertThat(exception.getMessage(), containsString("[stop]"));
    }

    public void testReasoning_EffortAndSummary() throws IOException {
        var json = serialize(
            request(
                List.of(userMessage("Hi")),
                null,
                null,
                new Reasoning(Reasoning.ReasoningEffort.HIGH, Reasoning.ReasoningSummary.AUTO, null, null),
                null
            ),
            true,
            null
        );
        assertThat(json, containsString("\"reasoning\":{\"effort\":\"high\",\"summary\":\"auto\"}"));
    }

    public void testReasoning_DisabledSendsNoneAndNoSummary() throws IOException {
        var json = serialize(
            request(
                List.of(userMessage("Hi")),
                null,
                null,
                new Reasoning(Reasoning.ReasoningEffort.HIGH, Reasoning.ReasoningSummary.DETAILED, null, false),
                null
            ),
            true,
            null
        );
        assertThat(json, containsString("\"reasoning\":{\"effort\":\"none\"}"));
    }

    public void testReasoning_EffortNoneSendsNoSummary() throws IOException {
        var json = serialize(
            request(
                List.of(userMessage("Hi")),
                null,
                null,
                new Reasoning(Reasoning.ReasoningEffort.NONE, Reasoning.ReasoningSummary.AUTO, null, null),
                null
            ),
            true,
            null
        );
        assertThat(json, containsString("\"reasoning\":{\"effort\":\"none\"}"));
    }

    public void testReasoning_ExcludeDropsSummary() throws IOException {
        var json = serialize(
            request(
                List.of(userMessage("Hi")),
                null,
                null,
                new Reasoning(Reasoning.ReasoningEffort.LOW, Reasoning.ReasoningSummary.AUTO, true, null),
                null
            ),
            true,
            null
        );
        assertThat(json, containsString("\"reasoning\":{\"effort\":\"low\"}"));
    }

    public void testReasoning_EnabledWithoutEffortSendsNothing() throws IOException {
        var json = serialize(request(List.of(userMessage("Hi")), null, null, new Reasoning(null, null, null, true), null), true, null);
        assertThat(json.contains("\"reasoning\""), is(false));
    }

    public void testToolLoopReplay() throws IOException {
        List<ReasoningDetail> details = List.of(
            new ReasoningDetail.SummaryReasoningDetail(FORMAT, "rs_1", 0L, "Thinking about weather"),
            new ReasoningDetail.EncryptedReasoningDetail(FORMAT, "rs_1", 1L, "blob-1"),
            // Another issuer's reasoning is never sent to OpenAI.
            new ReasoningDetail.TextReasoningDetail("anthropic-claude-v1", "rs_2", 2L, "claude thought", "sig"),
            // A summary alone is not replayed.
            new ReasoningDetail.SummaryReasoningDetail(FORMAT, "rs_3", 3L, "only a summary")
        );
        var assistant = new Message(
            new ContentString(""),
            "assistant",
            null,
            List.of(
                new ToolCall("call_1", new ToolCall.FunctionField("{\"city\":\"Paris\"}", "get_weather"), "function"),
                new ToolCall("call_2", new ToolCall.FunctionField("{\"city\":\"Rome\"}", "get_weather"), "function")
            ),
            "Thinking about weather",
            details
        );
        var messages = List.of(
            userMessage("Weather in Paris and Rome?"),
            assistant,
            new Message(new ContentString("sunny"), "tool", "call_1", null),
            new Message(new ContentString("rainy"), "tool", "call_2", null)
        );
        var json = serialize(request(messages, null, null, null, null), true, null);
        assertJsonEquals(json, """
            {
                "model": "gpt-6",
                "input": [
                    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Weather in Paris and Rome?"}]},
                    {
                        "type": "reasoning",
                        "id": "rs_1",
                        "summary": [{"type": "summary_text", "text": "Thinking about weather"}],
                        "encrypted_content": "blob-1"
                    },
                    {"type": "function_call", "call_id": "call_1", "name": "get_weather", "arguments": "{\\"city\\":\\"Paris\\"}"},
                    {"type": "function_call", "call_id": "call_2", "name": "get_weather", "arguments": "{\\"city\\":\\"Rome\\"}"},
                    {"type": "function_call_output", "call_id": "call_1", "output": "sunny"},
                    {"type": "function_call_output", "call_id": "call_2", "output": "rainy"}
                ],
                "stream": true,
                "store": false,
                "include": ["reasoning.encrypted_content"]
            }
            """);
    }

    public void testAssistantTextReplayInfersPhase() throws IOException {
        var messages = List.of(
            userMessage("Hi"),
            new Message(new ContentString("Hello there"), "assistant", null, null),
            userMessage("Again")
        );
        var json = serialize(request(messages, null, null, null, null), true, null);
        assertThat(
            json,
            containsString(
                "{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"Hello there\","
                    + "\"annotations\":[]}],\"phase\":\"final_answer\"}"
            )
        );
    }

    /**
     * Pins what replay can guarantee. The unified assistant message has one text content, its reasoning details and its
     * tool calls, but no item order and no phase. A response that went reasoning, commentary, reasoning, final answer
     * comes back from the output side as both reasoning items and the two texts joined into one content, so it is
     * replayed as its reasoning items in their original order, then one message, then the tool calls. The phase is
     * inferred: text alongside tool calls is commentary, anything else is the final answer. EIS replays the same way.
     */
    public void testReplayKeepsReasoningOrderButNotInterleavingOrPhases() throws IOException {
        List<ReasoningDetail> details = List.of(
            new ReasoningDetail.EncryptedReasoningDetail(FORMAT, "rs_1", 0L, "blob-1"),
            new ReasoningDetail.EncryptedReasoningDetail(FORMAT, "rs_2", 1L, "blob-2")
        );
        var assistant = new Message(new ContentString("Let me check.\n\nIt is sunny."), "assistant", null, null, null, details);
        var json = serialize(
            request(List.of(userMessage("Weather?"), assistant, userMessage("Thanks")), null, null, null, null),
            true,
            null
        );
        assertJsonEquals(json, """
            {
                "model": "gpt-6",
                "input": [
                    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Weather?"}]},
                    {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "blob-1"},
                    {"type": "reasoning", "id": "rs_2", "summary": [], "encrypted_content": "blob-2"},
                    {
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "Let me check.\\n\\nIt is sunny.", "annotations": []}],
                        "phase": "final_answer"
                    },
                    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Thanks"}]}
                ],
                "stream": true,
                "store": false,
                "include": ["reasoning.encrypted_content"]
            }
            """);
    }

    public void testImageAndFileContent() throws IOException {
        var content = new ContentObjects(
            List.of(
                new ContentObject.ContentObjectText("Describe"),
                new ContentObject.ContentObjectImage(
                    new ContentObject.ContentObjectImage.ContentObjectImageUrl("https://img.example/a.png", null)
                ),
                new ContentObject.ContentObjectFile(new ContentObject.ContentObjectFile.ContentObjectFileFields(null, "file-123", null))
            )
        );
        var json = serialize(request(List.of(new Message(content, "user", null, null)), null, null, null, null), true, null);
        assertThat(
            json,
            containsString(
                "[{\"type\":\"input_text\",\"text\":\"Describe\"},"
                    + "{\"type\":\"input_image\",\"image_url\":\"https://img.example/a.png\",\"detail\":\"auto\"},"
                    + "{\"type\":\"input_file\",\"file_id\":\"file-123\"}]"
            )
        );
    }

    public void testUnsupportedRoleIsRejected() throws IOException {
        var exception = expectThrows(
            ElasticsearchStatusException.class,
            () -> serialize(
                request(List.of(new Message(new ContentString("x"), "function", null, null)), null, null, null, null),
                true,
                null
            )
        );
        assertThat(exception.status(), is(RestStatus.BAD_REQUEST));
    }

    public void testToolMessageWithoutCallIdIsRejected() throws IOException {
        var exception = expectThrows(
            ElasticsearchStatusException.class,
            () -> serialize(request(List.of(new Message(new ContentString("x"), "tool", null, null)), null, null, null, null), true, null)
        );
        assertThat(exception.status(), is(RestStatus.BAD_REQUEST));
    }

    private static Message userMessage(String text) {
        return new Message(new ContentString(text), "user", null, null);
    }

    private static UnifiedCompletionRequestBody request(
        List<Message> messages,
        @Nullable List<Tool> tools,
        @Nullable ToolChoice toolChoice,
        @Nullable Reasoning reasoning,
        @Nullable List<String> stop
    ) {
        return new UnifiedCompletionRequestBody(messages, null, null, stop, null, toolChoice, tools, null, reasoning, null, null);
    }

    private static String serialize(UnifiedCompletionRequestBody body, boolean stream, @Nullable String user) {
        return Strings.toString(new OpenAiResponsesRequestEntity(new UnifiedChatInput(body, stream), "gpt-6", user, FORMAT));
    }
}
