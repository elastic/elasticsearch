/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.completion.ReasoningDetail;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionUsageResponse;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Translation of Responses API output shared by the streaming and non-streaming paths, so both agree on finish
 * reasons, usage and reasoning details.
 */
final class OpenAiResponsesOutput {

    private static final Logger logger = LogManager.getLogger(OpenAiResponsesOutput.class);

    static final String CHAT_COMPLETION_OBJECT = "chat.completion";
    static final String CHAT_COMPLETION_CHUNK_OBJECT = "chat.completion.chunk";
    static final String ASSISTANT_ROLE = "assistant";
    static final String FUNCTION_TYPE = "function";

    static final String STOP = "stop";
    static final String TOOL_CALLS = "tool_calls";
    static final String LENGTH = "length";
    static final String CONTENT_FILTER = "content_filter";

    /**
     * Joins text from separate output items or reasoning parts, as each summary part starts with its own heading.
     */
    static final String ITEM_SEPARATOR = "\n\n";

    private OpenAiResponsesOutput() {}

    /**
     * Thrown when the upstream reports a failed response or an error event, or when the output cannot be used.
     */
    static final class ResponsesFailure extends Exception {
        private final String code;

        ResponsesFailure(@Nullable String code, String message) {
            super(message);
            this.code = code;
        }

        @Nullable
        String code() {
            return code;
        }

        /**
         * The failure in the OpenAI error shape the unified chat completion error parser reads.
         */
        String toErrorJson() {
            var error = new StringBuilder("{\"error\":{\"type\":\"responses_failure\",\"message\":");
            appendJsonString(error, getMessage() == null ? "" : getMessage());
            if (code != null) {
                error.append(",\"code\":");
                appendJsonString(error, code);
            }
            return error.append("}}").toString();
        }

        private static void appendJsonString(StringBuilder builder, String value) {
            builder.append('"');
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                switch (c) {
                    case '"' -> builder.append("\\\"");
                    case '\\' -> builder.append("\\\\");
                    case '\n' -> builder.append("\\n");
                    case '\r' -> builder.append("\\r");
                    case '\t' -> builder.append("\\t");
                    default -> {
                        if (c < 0x20) {
                            builder.append(String.format(java.util.Locale.ROOT, "\\u%04x", (int) c));
                        } else {
                            builder.append(c);
                        }
                    }
                }
            }
            builder.append('"');
        }
    }

    /**
     * The finish reason of a completed or incomplete response. A failed response, or one carrying an error, is a
     * failure. Only an output cutoff is {@code length}, because a client may retry that with a bigger budget, which does
     * nothing for a response that ended at a boundary.
     */
    static String finishReason(Map<String, Object> response, boolean calledTool) throws ResponsesFailure {
        var status = string(response, "status");
        var error = map(response, "error");
        if ("failed".equals(status) || error != null) {
            throw failure(error);
        }
        if ("completed".equals(status)) {
            return calledTool ? TOOL_CALLS : STOP;
        }
        if ("incomplete".equals(status)) {
            var details = map(response, "incomplete_details");
            var reason = details == null ? null : string(details, "reason");
            if (reason == null) {
                return LENGTH;
            }
            return switch (reason) {
                case "max_output_tokens" -> LENGTH;
                case "content_filter" -> CONTENT_FILTER;
                case "max_messages", "steered" -> calledTool ? TOOL_CALLS : STOP;
                default -> {
                    logger.warn("Unhandled OpenAI Responses incomplete reason [{}], treating it as [length]", reason);
                    yield LENGTH;
                }
            };
        }
        throw new ResponsesFailure(null, "Unexpected OpenAI Responses status [" + status + "]");
    }

    static ResponsesFailure failure(@Nullable Map<String, Object> error) {
        if (error == null) {
            return new ResponsesFailure(null, "OpenAI Responses request failed");
        }
        var message = string(error, "message");
        return new ResponsesFailure(string(error, "code"), message == null ? "OpenAI Responses request failed" : message);
    }

    /**
     * Usage as Chat Completions reports it. Responses input and output counts are inclusive of cached and reasoning tokens,
     * as Chat Completions prompt and completion counts are, so they map without adjustment.
     */
    @Nullable
    static ChatCompletionUsageResponse usage(Map<String, Object> response) {
        var usage = map(response, "usage");
        if (usage == null) {
            return null;
        }
        var input = integer(usage, "input_tokens");
        var output = integer(usage, "output_tokens");
        var total = integer(usage, "total_tokens");
        var inputDetails = map(usage, "input_tokens_details");
        var outputDetails = map(usage, "output_tokens_details");
        var cached = inputDetails == null ? null : positiveOrNull(integer(inputDetails, "cached_tokens"));
        var cacheWrite = inputDetails == null ? null : positiveOrNull(integer(inputDetails, "cache_write_tokens"));
        var reasoning = outputDetails == null ? null : positiveOrNull(integer(outputDetails, "reasoning_tokens"));
        int promptTokens = input == null ? 0 : input;
        int completionTokens = output == null ? 0 : output;
        return new ChatCompletionUsageResponse(
            completionTokens,
            promptTokens,
            total == null ? promptTokens + completionTokens : total,
            ChatCompletionUsageResponse.PromptTokensDetails.ofNullable(cached, cacheWrite),
            ChatCompletionUsageResponse.CompletionTokenDetails.ofNullable(reasoning)
        );
    }

    /**
     * The reasoning details of a reasoning output item: one text detail per raw reasoning part, one summary detail per
     * summary part, then one encrypted detail. All carry the item id and {@code format}, which the request side needs to
     * replay them. {@code exclude} drops the text and summaries but keeps the encrypted detail, which replay needs.
     */
    static List<ReasoningDetail> reasoningDetails(Map<String, Object> item, String format, long nextIndex, boolean exclude) {
        var id = string(item, "id");
        var details = new ArrayList<ReasoningDetail>();
        if (exclude == false) {
            for (var text : partTexts(item, "content")) {
                details.add(new ReasoningDetail.TextReasoningDetail(format, id, nextIndex + details.size(), text, null));
            }
            for (var summary : partTexts(item, "summary")) {
                details.add(new ReasoningDetail.SummaryReasoningDetail(format, id, nextIndex + details.size(), summary));
            }
        }
        var encrypted = string(item, "encrypted_content");
        if (encrypted != null && encrypted.isEmpty() == false) {
            details.add(new ReasoningDetail.EncryptedReasoningDetail(format, id, nextIndex + details.size(), encrypted));
        }
        return details;
    }

    /**
     * The non-empty texts of a reasoning item's {@code content} or {@code summary} parts, in order.
     */
    static List<String> partTexts(Map<String, Object> item, String field) {
        var texts = new ArrayList<String>();
        for (var part : maps(item, field)) {
            var text = string(part, "text");
            if (text != null && text.isEmpty() == false) {
                texts.add(text);
            }
        }
        return texts;
    }

    /**
     * The id a tool result references: the call id, or the item id when the call id is missing.
     */
    @Nullable
    static String toolCallId(Map<String, Object> call) {
        var callId = string(call, "call_id");
        return callId == null || callId.isEmpty() ? string(call, "id") : callId;
    }

    @Nullable
    static String string(Map<String, Object> map, String field) {
        return map.get(field) instanceof String value ? value : null;
    }

    @Nullable
    static Integer integer(Map<String, Object> map, String field) {
        return map.get(field) instanceof Number value ? value.intValue() : null;
    }

    @Nullable
    static Long longValue(Map<String, Object> map, String field) {
        return map.get(field) instanceof Number value ? value.longValue() : null;
    }

    @Nullable
    @SuppressWarnings("unchecked")
    static Map<String, Object> map(Map<String, Object> map, String field) {
        return map.get(field) instanceof Map<?, ?> value ? (Map<String, Object>) value : null;
    }

    /**
     * The objects of a JSON array field, skipping anything that is not an object.
     */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> maps(Map<String, Object> map, String field) {
        if (map.get(field) instanceof List<?> list) {
            var result = new ArrayList<Map<String, Object>>(list.size());
            for (var element : list) {
                if (element instanceof Map<?, ?> value) {
                    result.add((Map<String, Object>) value);
                }
            }
            return result;
        }
        return List.of();
    }

    @Nullable
    private static Integer positiveOrNull(@Nullable Integer value) {
        return value == null || value <= 0 ? null : value;
    }
}
