/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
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
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.string;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.toolCallId;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.usage;

/**
 * Converts a non-streaming Responses API response to a single assistant message. EIS follows the same rules in its
 * Responses adapter's {@code responses_to_unified_adapter.go}.
 */
public final class OpenAiResponsesResponseEntity {

    private static final Logger logger = LogManager.getLogger(OpenAiResponsesResponseEntity.class);

    private OpenAiResponsesResponseEntity() {}

    /**
     * Converts the response:
     * <ul>
     *   <li>Output items are converted in order.</li>
     *   <li>The finish reason follows {@link OpenAiResponsesOutput#finishReason}.</li>
     *   <li>A response whose only output was unsupported fails.</li>
     *   <li>Texts and refusals from separate message items, and reasoning parts, join with a blank line.</li>
     * </ul>
     */
    static ChatCompletionChunkResponse convertResponse(byte[] body, String format, boolean exclude) throws ResponsesFailure {
        Map<String, Object> response = XContentHelper.convertToMap(JsonXContent.jsonXContent, body, 0, body.length, false);
        var converted = convertOutput(maps(response, "output"), exclude, format);
        var finishReason = finishReason(response, converted.toolCalls.isEmpty() == false);
        if (converted.unsupported && converted.empty()) {
            throw new ResponsesFailure(null, "OpenAI Responses output contained only unsupported items");
        }

        var message = new ChatCompletionMessageResponse(
            joined(converted.texts),
            joined(converted.refusals),
            ASSISTANT_ROLE,
            converted.toolCalls.isEmpty() ? null : converted.toolCalls,
            joined(converted.reasoning),
            converted.details.isEmpty() ? null : converted.details
        );
        return new ChatCompletionChunkResponse(
            string(response, "id"),
            List.of(new ChatCompletionChoiceResponse(message, finishReason, 0)),
            string(response, "model"),
            CHAT_COMPLETION_OBJECT,
            usage(response)
        );
    }

    private static final class ConvertedOutput {
        private final List<String> texts = new ArrayList<>();
        private final List<String> refusals = new ArrayList<>();
        private final List<String> reasoning = new ArrayList<>();
        private final List<ReasoningDetail> details = new ArrayList<>();
        private final List<ChatCompletionToolCallResponse> toolCalls = new ArrayList<>();
        /** Set when an output item of a type this class doesn't carry was skipped. */
        private boolean unsupported;

        private boolean empty() {
            return texts.isEmpty() && refusals.isEmpty() && reasoning.isEmpty() && details.isEmpty() && toolCalls.isEmpty();
        }
    }

    /**
     * Converts output items:
     * <ul>
     *   <li>A reasoning item adds its details, and unless excluded, its text and summary parts.</li>
     *   <li>A message adds its text and refusal. A message with parts but none supported counts as unsupported.</li>
     *   <li>A function call adds a tool call. It needs a call id or an item id, and a name.</li>
     *   <li>Any other item is skipped and counts as unsupported.</li>
     * </ul>
     */
    private static ConvertedOutput convertOutput(List<Map<String, Object>> output, boolean exclude, String format) throws ResponsesFailure {
        var converted = new ConvertedOutput();
        for (var item : output) {
            var type = string(item, "type");
            switch (type == null ? "" : type) {
                case "reasoning" -> {
                    converted.details.addAll(OpenAiResponsesReasoningItem.fromOutputItem(item, format, converted.details.size(), exclude));
                    if (exclude == false) {
                        converted.reasoning.addAll(partTexts(item, "content"));
                        converted.reasoning.addAll(partTexts(item, "summary"));
                    }
                }
                case "message" -> {
                    var parts = messageParts(item);
                    if (maps(item, "content").isEmpty() == false && parts.hasSupportedPart() == false) {
                        converted.unsupported = true;
                    }
                    if (parts.text().isEmpty() == false) {
                        converted.texts.add(parts.text());
                    }
                    if (parts.refusal().isEmpty() == false) {
                        converted.refusals.add(parts.refusal());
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
                    converted.toolCalls.add(
                        new ChatCompletionToolCallResponse(
                            converted.toolCalls.size(),
                            id,
                            new ChatCompletionToolCallResponse.Function(arguments == null ? "" : arguments, name),
                            FUNCTION_TYPE
                        )
                    );
                }
                default -> {
                    logger.debug("Skipping unsupported OpenAI Responses output item [{}]", type);
                    converted.unsupported = true;
                }
            }
        }
        return converted;
    }

    private record MessageParts(String text, String refusal, boolean hasSupportedPart) {}

    /**
     * A message's {@code output_text} parts concatenated into its text, and its {@code refusal} parts into its refusal,
     * without a separator. Other part kinds are skipped. {@code hasSupportedPart} says whether it had a part of those two
     * kinds, even an empty one.
     */
    private static MessageParts messageParts(Map<String, Object> message) {
        var text = new StringBuilder();
        var refusal = new StringBuilder();
        var hasSupportedPart = false;
        for (var part : maps(message, "content")) {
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
        return new MessageParts(text.toString(), refusal.toString(), hasSupportedPart);
    }

    @Nullable
    private static String joined(List<String> parts) {
        return parts.isEmpty() ? null : String.join(ITEM_SEPARATOR, parts);
    }

    private static void appendIfPresent(StringBuilder builder, @Nullable String text) {
        if (text != null) {
            builder.append(text);
        }
    }
}
