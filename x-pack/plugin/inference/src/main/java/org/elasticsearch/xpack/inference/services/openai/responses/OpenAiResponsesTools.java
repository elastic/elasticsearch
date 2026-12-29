/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.completion.ContentObject;
import org.elasticsearch.inference.completion.Message;
import org.elasticsearch.inference.completion.Tool;
import org.elasticsearch.inference.completion.ToolCall;
import org.elasticsearch.inference.completion.ToolChoice;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.ARGUMENTS_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.CALL_ID_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.FUNCTION_CALL_OUTPUT_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.FUNCTION_CALL_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.FUNCTION_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.NAME_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.OUTPUT_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.TOOLS_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.TOOL_CHOICE_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.TOOL_ROLE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.TYPE_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.badRequest;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.contentParts;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.inputContent;

/**
 * Converts unified {@code tools} and {@code tool_choice} to the Responses API, and replays tool calls and their results.
 * EIS follows the same rules in its Responses adapter's {@code tools.go}.
 */
final class OpenAiResponsesTools {

    private OpenAiResponsesTools() {}

    /**
     * Converts function tools to flat Responses function tools. No tools means no {@code tools} field.
     */
    static void convertTools(XContentBuilder builder, @Nullable List<Tool> tools) throws IOException {
        if (tools == null || tools.isEmpty()) {
            return;
        }
        builder.startArray(TOOLS_FIELD);
        for (var tool : tools) {
            functionTool(builder, tool);
        }
        builder.endArray();
    }

    /**
     * Converts one function tool:
     * <ul>
     *   <li>Only function tools are supported.</li>
     *   <li>The function's fields move up a level, because Responses tools are flat.</li>
     *   <li>A tool without parameters gets an empty object schema, because Responses requires one.</li>
     *   <li>An unset {@code strict} is sent as false. Responses would otherwise try to make the schema strict, which turns
     *   optional parameters into required ones, while Chat Completions treats it as non-strict.</li>
     * </ul>
     */
    private static void functionTool(XContentBuilder builder, Tool tool) throws IOException {
        if (FUNCTION_TYPE.equals(tool.type()) == false || tool.function() == null) {
            throw badRequest(Strings.format("Unsupported tool type [%s]", tool.type()));
        }
        var function = tool.function();
        builder.startObject();
        builder.field(TYPE_FIELD, FUNCTION_TYPE);
        builder.field(NAME_FIELD, function.name());
        if (function.description() != null) {
            builder.field("description", function.description());
        }
        if (function.parameters() != null) {
            builder.field("parameters", function.parameters());
        } else {
            builder.startObject("parameters");
            builder.field(TYPE_FIELD, "object");
            builder.startObject("properties").endObject();
            builder.startArray("required").endArray();
            builder.field("additionalProperties", false);
            builder.endObject();
        }
        builder.field("strict", function.strict() != null && function.strict());
        builder.endObject();
    }

    /**
     * Converts {@code tool_choice}:
     * <ul>
     *   <li>{@code auto} and {@code none} are sent as they are, and dropped when there are no tools, because Responses
     *   rejects a tool choice without tools.</li>
     *   <li>{@code required} needs tools.</li>
     *   <li>A named choice needs tools, must be of type {@code function}, and must name one of the tools, so a typo fails
     *   here instead of reaching OpenAI as a different request.</li>
     * </ul>
     */
    static void toolChoice(XContentBuilder builder, @Nullable ToolChoice toolChoice, @Nullable List<Tool> tools) throws IOException {
        var hasTools = tools != null && tools.isEmpty() == false;
        switch (toolChoice) {
            case null -> {
            }
            case ToolChoice.ToolChoiceString choice -> {
                var value = choice.value();
                switch (value) {
                    case "auto", "none" -> {
                        if (hasTools) {
                            builder.field(TOOL_CHOICE_FIELD, value);
                        }
                    }
                    case "required" -> {
                        if (hasTools == false) {
                            throw badRequest("[tool_choice] [required] requires [tools]");
                        }
                        builder.field(TOOL_CHOICE_FIELD, value);
                    }
                    default -> throw badRequest(Strings.format("Unsupported [tool_choice] [%s]", value));
                }
            }
            case ToolChoice.ToolChoiceObject choice -> {
                if (hasTools == false) {
                    throw badRequest("[tool_choice] with a function requires [tools]");
                }
                if (FUNCTION_TYPE.equals(choice.type()) == false) {
                    throw badRequest(Strings.format("Unsupported [tool_choice.type] [%s]", choice.type()));
                }
                if (choice.function() == null || Strings.isNullOrEmpty(choice.function().name())) {
                    throw badRequest("[tool_choice.function.name] is required");
                }
                var name = choice.function().name();
                if (tools.stream().noneMatch(tool -> tool.function() != null && name.equals(tool.function().name()))) {
                    throw badRequest(Strings.format("[tool_choice] function [%s] is not in [tools]", name));
                }
                builder.startObject(TOOL_CHOICE_FIELD);
                builder.field(TYPE_FIELD, FUNCTION_TYPE);
                builder.field(NAME_FIELD, choice.function().name());
                builder.endObject();
            }
        }
    }

    /**
     * Replays an assistant's tool calls:
     * <ul>
     *   <li>Each becomes a {@code function_call} with its {@code call_id}. The unified message has no {@code fc_} item id
     *   to send.</li>
     *   <li>A call needs an id and a function name, and only function calls are supported.</li>
     *   <li>Missing arguments are sent as {@code {}}.</li>
     * </ul>
     *
     * @return whether any call was written
     */
    static boolean functionCalls(XContentBuilder builder, @Nullable List<ToolCall> toolCalls) throws IOException {
        if (toolCalls == null || toolCalls.isEmpty()) {
            return false;
        }
        for (var toolCall : toolCalls) {
            if (toolCall.type() != null && FUNCTION_TYPE.equals(toolCall.type()) == false) {
                throw badRequest(Strings.format("Unsupported tool call type [%s]", toolCall.type()));
            }
            if (Strings.isNullOrEmpty(toolCall.id())) {
                throw badRequest("[tool_calls.id] is required");
            }
            if (toolCall.function() == null || Strings.isNullOrEmpty(toolCall.function().name())) {
                throw badRequest("[tool_calls.function.name] is required");
            }
            builder.startObject();
            builder.field(TYPE_FIELD, FUNCTION_CALL_TYPE);
            builder.field(CALL_ID_FIELD, toolCall.id());
            builder.field(NAME_FIELD, toolCall.function().name());
            var arguments = toolCall.function().arguments();
            builder.field(ARGUMENTS_FIELD, Strings.isNullOrEmpty(arguments) ? "{}" : arguments);
            builder.endObject();
        }
        return true;
    }

    /**
     * Converts a tool message to a {@code function_call_output}. It needs its {@code tool_call_id}, sent as
     * {@code call_id}.
     */
    static void functionCallOutput(XContentBuilder builder, Message message) throws IOException {
        if (Strings.isNullOrEmpty(message.toolCallId())) {
            throw badRequest("[tool_call_id] is required for [tool] messages");
        }
        builder.startObject();
        builder.field(TYPE_FIELD, FUNCTION_CALL_OUTPUT_TYPE);
        builder.field(CALL_ID_FIELD, message.toolCallId());
        toolOutput(builder, contentParts(message.content()));
        builder.endObject();
    }

    /**
     * Text-only output, including none, is sent as one string with its parts concatenated. Output with images or files is
     * sent as parts, skipping empty text parts, which the upstream rejects.
     */
    private static void toolOutput(XContentBuilder builder, List<ContentObject> parts) throws IOException {
        if (parts.stream().allMatch(part -> part instanceof ContentObject.ContentObjectText)) {
            var output = new StringBuilder();
            for (var part : parts) {
                output.append(((ContentObject.ContentObjectText) part).text());
            }
            builder.field(OUTPUT_FIELD, output.toString());
            return;
        }
        builder.startArray(OUTPUT_FIELD);
        for (var part : parts) {
            if (part instanceof ContentObject.ContentObjectText text && Strings.isNullOrEmpty(text.text())) {
                continue;
            }
            inputContent(builder, part, TOOL_ROLE);
        }
        builder.endArray();
    }
}
