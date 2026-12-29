/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.inference.completion.ReasoningDetail;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionChoiceResponse;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionChunkResponse;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionMessageResponse;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionToolCallResponse;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.ASSISTANT_ROLE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.CHAT_COMPLETION_OBJECT;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.FUNCTION_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.ITEM_SEPARATOR;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.ResponsesFailure;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.finishReason;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.maps;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.partTexts;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.reasoningDetails;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.string;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.toolCallId;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.usage;

/**
 * Parses a non-streaming Responses API response into a single assistant message, flattening the ordered output items:
 * message text joins into {@code content} (separate messages with a blank line), refusals into {@code refusal},
 * reasoning into {@code reasoning} and {@code reasoning_details}, and function calls into {@code tool_calls}.
 */
public final class OpenAiResponsesResponseEntity {

    private static final Logger logger = LogManager.getLogger(OpenAiResponsesResponseEntity.class);

    private OpenAiResponsesResponseEntity() {}

    static ChatCompletionChunkResponse fromResponse(byte[] body, String format, boolean exclude) throws ResponsesFailure {
        Map<String, Object> response = XContentHelper.convertToMap(JsonXContent.jsonXContent, body, 0, body.length, false);

        var texts = new ArrayList<String>();
        var refusals = new ArrayList<String>();
        var reasoning = new ArrayList<String>();
        var details = new ArrayList<ReasoningDetail>();
        var toolCalls = new ArrayList<ChatCompletionToolCallResponse>();
        var unsupported = false;

        for (var item : maps(response, "output")) {
            var type = string(item, "type");
            switch (type == null ? "" : type) {
                case "reasoning" -> {
                    if (exclude == false) {
                        reasoning.addAll(partTexts(item, "content"));
                        reasoning.addAll(partTexts(item, "summary"));
                    }
                    details.addAll(reasoningDetails(item, format, details.size(), exclude));
                }
                case "message" -> {
                    var text = new StringBuilder();
                    var refusal = new StringBuilder();
                    var parts = maps(item, "content");
                    var hasSupportedPart = false;
                    for (var part : parts) {
                        var partType = string(part, "type");
                        if ("output_text".equals(partType)) {
                            hasSupportedPart = true;
                            appendIfPresent(text, string(part, "text"));
                        } else if ("refusal".equals(partType)) {
                            hasSupportedPart = true;
                            appendIfPresent(refusal, string(part, "refusal"));
                        } else {
                            logger.debug("Skipping unsupported OpenAI Responses message content [{}]", partType);
                        }
                    }
                    if (parts.isEmpty() == false && hasSupportedPart == false) {
                        unsupported = true;
                    }
                    if (text.isEmpty() == false) {
                        texts.add(text.toString());
                    }
                    if (refusal.isEmpty() == false) {
                        refusals.add(refusal.toString());
                    }
                }
                case "function_call" -> {
                    var id = toolCallId(item);
                    var name = string(item, "name");
                    if (id == null || id.isEmpty()) {
                        throw new ResponsesFailure(null, "OpenAI Responses function call [" + name + "] has neither an id nor a call_id");
                    }
                    if (name == null || name.isEmpty()) {
                        throw new ResponsesFailure(null, "OpenAI Responses function call [" + id + "] has no name");
                    }
                    var arguments = string(item, "arguments");
                    toolCalls.add(
                        new ChatCompletionToolCallResponse(
                            toolCalls.size(),
                            id,
                            new ChatCompletionToolCallResponse.Function(arguments == null ? "" : arguments, name),
                            FUNCTION_TYPE
                        )
                    );
                }
                default -> {
                    logger.debug("Skipping unsupported OpenAI Responses output item [{}]", type);
                    unsupported = true;
                }
            }
        }

        var finishReason = finishReason(response, toolCalls.isEmpty() == false);
        var empty = texts.isEmpty() && refusals.isEmpty() && reasoning.isEmpty() && details.isEmpty() && toolCalls.isEmpty();
        if (unsupported && empty) {
            throw new ResponsesFailure(null, "OpenAI Responses output contained only unsupported items");
        }

        var message = new ChatCompletionMessageResponse(
            texts.isEmpty() ? null : String.join(ITEM_SEPARATOR, texts),
            refusals.isEmpty() ? null : String.join(ITEM_SEPARATOR, refusals),
            ASSISTANT_ROLE,
            toolCalls.isEmpty() ? null : toolCalls,
            reasoning.isEmpty() ? null : String.join(ITEM_SEPARATOR, reasoning),
            details.isEmpty() ? null : details
        );
        return new ChatCompletionChunkResponse(
            string(response, "id"),
            List.of(new ChatCompletionChoiceResponse(message, finishReason, 0)),
            string(response, "model"),
            CHAT_COMPLETION_OBJECT,
            usage(response)
        );
    }

    private static void appendIfPresent(StringBuilder builder, String text) {
        if (text != null) {
            builder.append(text);
        }
    }
}
