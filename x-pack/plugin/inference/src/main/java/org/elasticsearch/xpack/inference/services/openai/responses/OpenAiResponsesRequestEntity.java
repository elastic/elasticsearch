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
import org.elasticsearch.inference.completion.Content;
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
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.inference.external.http.sender.UnifiedChatInput;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Serializes a unified chat completion request for the OpenAI Responses API ({@code POST /v1/responses}).
 * <p>
 * This class only translates the request body: it knows nothing about authentication, the endpoint configuration or
 * the transport, so other services that speak the Responses API can reuse it.
 * <p>
 * Every request is stateless. {@code store} is false, because the Responses API otherwise keeps inputs and outputs for
 * 30 days, and encrypted reasoning is always requested, because with nothing stored it is the only way to carry
 * reasoning into the next turn. Reasoning details are replayed only when they carry {@code reasoningFormat}, since
 * encrypted reasoning is bound to the issuer that produced it.
 * <p>
 * Only values the caller set are translated, so the provider's defaults apply to everything else. {@code stop} has no
 * Responses equivalent and is rejected. {@code cache_control} and {@code session_id} never reach this class, because
 * the service rejects them before sending.
 */
public class OpenAiResponsesRequestEntity implements ToXContentObject {

    static final String MODEL_FIELD = "model";
    static final String INPUT_FIELD = "input";
    static final String STREAM_FIELD = "stream";
    static final String STORE_FIELD = "store";
    static final String INCLUDE_FIELD = "include";
    static final String ENCRYPTED_REASONING_INCLUDE = "reasoning.encrypted_content";
    static final String MAX_OUTPUT_TOKENS_FIELD = "max_output_tokens";
    static final String TEMPERATURE_FIELD = "temperature";
    static final String TOP_P_FIELD = "top_p";
    static final String TOOLS_FIELD = "tools";
    static final String TOOL_CHOICE_FIELD = "tool_choice";
    static final String REASONING_FIELD = "reasoning";
    static final String EFFORT_FIELD = "effort";
    static final String SUMMARY_FIELD = "summary";
    static final String USER_FIELD = "user";
    static final String NONE_EFFORT = "none";

    static final String TYPE_FIELD = "type";
    static final String ROLE_FIELD = "role";
    static final String CONTENT_FIELD = "content";
    static final String TEXT_FIELD = "text";
    static final String ID_FIELD = "id";
    static final String NAME_FIELD = "name";
    static final String CALL_ID_FIELD = "call_id";
    static final String ARGUMENTS_FIELD = "arguments";
    static final String OUTPUT_FIELD = "output";
    static final String PHASE_FIELD = "phase";
    static final String ENCRYPTED_CONTENT_FIELD = "encrypted_content";

    static final String MESSAGE_TYPE = "message";
    static final String FUNCTION_TYPE = "function";
    static final String FUNCTION_CALL_TYPE = "function_call";
    static final String FUNCTION_CALL_OUTPUT_TYPE = "function_call_output";
    static final String REASONING_TYPE = "reasoning";
    static final String INPUT_TEXT_TYPE = "input_text";
    static final String INPUT_IMAGE_TYPE = "input_image";
    static final String INPUT_FILE_TYPE = "input_file";
    static final String OUTPUT_TEXT_TYPE = "output_text";
    static final String SUMMARY_TEXT_TYPE = "summary_text";
    static final String REASONING_TEXT_TYPE = "reasoning_text";

    static final String SYSTEM_ROLE = "system";
    static final String DEVELOPER_ROLE = "developer";
    static final String USER_ROLE = "user";
    static final String ASSISTANT_ROLE = "assistant";
    static final String TOOL_ROLE = "tool";

    static final String COMMENTARY_PHASE = "commentary";
    static final String FINAL_ANSWER_PHASE = "final_answer";

    private final UnifiedCompletionRequestBody request;
    private final boolean stream;
    private final String modelId;
    @Nullable
    private final String user;
    private final String reasoningFormat;

    /**
     * @param unifiedChatInput the caller's request
     * @param modelId          the model to call
     * @param user             the end-user identifier to send, or null
     * @param reasoningFormat  the {@code format} label of reasoning details this issuer produces and accepts back
     */
    public OpenAiResponsesRequestEntity(UnifiedChatInput unifiedChatInput, String modelId, @Nullable String user, String reasoningFormat) {
        Objects.requireNonNull(unifiedChatInput);
        this.request = unifiedChatInput.getRequest();
        this.stream = unifiedChatInput.stream();
        this.modelId = Objects.requireNonNull(modelId);
        this.user = user;
        this.reasoningFormat = Objects.requireNonNull(reasoningFormat);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        if (request.stop() != null && request.stop().isEmpty() == false) {
            throw badRequest("[stop] is not supported by the OpenAI Responses API");
        }

        builder.startObject();
        builder.field(MODEL_FIELD, modelId);

        builder.startArray(INPUT_FIELD);
        if (request.messages() != null) {
            for (var message : request.messages()) {
                writeMessage(builder, message);
            }
        }
        builder.endArray();

        builder.field(STREAM_FIELD, stream);
        builder.field(STORE_FIELD, false);
        builder.array(INCLUDE_FIELD, ENCRYPTED_REASONING_INCLUDE);

        if (request.maxCompletionTokens() != null) {
            builder.field(MAX_OUTPUT_TOKENS_FIELD, request.maxCompletionTokens());
        }
        if (request.temperature() != null) {
            builder.field(TEMPERATURE_FIELD, request.temperature());
        }
        if (request.topP() != null) {
            builder.field(TOP_P_FIELD, request.topP());
        }

        var hasTools = request.tools() != null && request.tools().isEmpty() == false;
        if (hasTools) {
            builder.startArray(TOOLS_FIELD);
            for (var tool : request.tools()) {
                writeTool(builder, tool);
            }
            builder.endArray();
        }
        writeToolChoice(builder, request.toolChoice(), request.tools());

        if (request.reasoning() != null) {
            writeReasoning(builder, request.reasoning());
        }
        if (Strings.isNullOrEmpty(user) == false) {
            builder.field(USER_FIELD, user);
        }

        builder.endObject();
        return builder;
    }

    private void writeMessage(XContentBuilder builder, Message message) throws IOException {
        var role = message.role();
        if (role == null) {
            throw badRequest("[role] is required for every message");
        }
        switch (role) {
            case SYSTEM_ROLE, DEVELOPER_ROLE, USER_ROLE -> writeInputMessage(builder, role, message.content());
            case ASSISTANT_ROLE -> writeAssistantItems(builder, message);
            case TOOL_ROLE -> writeFunctionCallOutput(builder, message);
            default -> throw badRequest(Strings.format("Unsupported message role [%s] for the OpenAI Responses API", role));
        }
    }

    private static void writeInputMessage(XContentBuilder builder, String role, @Nullable Content content) throws IOException {
        var parts = contentParts(content);
        if (parts.isEmpty()) {
            throw badRequest(Strings.format("[%s] message content is required", role));
        }
        builder.startObject();
        builder.field(TYPE_FIELD, MESSAGE_TYPE);
        builder.field(ROLE_FIELD, role);
        builder.startArray(CONTENT_FIELD);
        for (var part : parts) {
            writeInputContent(builder, part, role);
        }
        builder.endArray();
        builder.endObject();
    }

    /**
     * An assistant turn is replayed as its reasoning items, then its text as one message, then its tool calls, which is
     * the order the Responses API produced them in.
     */
    private void writeAssistantItems(XContentBuilder builder, Message message) throws IOException {
        var wroteItem = writeReasoningItems(builder, message.reasoningDetails());

        var texts = new ArrayList<String>();
        for (var part : contentParts(message.content())) {
            if (part instanceof ContentObject.ContentObjectText text) {
                // An empty string is the placeholder content of a tool-call turn, not text to replay.
                if (Strings.isNullOrEmpty(text.text()) == false) {
                    texts.add(text.text());
                }
            } else {
                throw badRequest("[assistant] messages only support text content");
            }
        }

        var hasToolCalls = message.toolCalls() != null && message.toolCalls().isEmpty() == false;
        if (texts.isEmpty() == false) {
            builder.startObject();
            builder.field(TYPE_FIELD, MESSAGE_TYPE);
            builder.field(ROLE_FIELD, ASSISTANT_ROLE);
            builder.startArray(CONTENT_FIELD);
            for (var text : texts) {
                builder.startObject();
                builder.field(TYPE_FIELD, OUTPUT_TEXT_TYPE);
                builder.field(TEXT_FIELD, text);
                builder.startArray("annotations").endArray();
                builder.endObject();
            }
            builder.endArray();
            // The unified message has no phase, so infer it: text sent alongside tool calls is commentary.
            builder.field(PHASE_FIELD, hasToolCalls ? COMMENTARY_PHASE : FINAL_ANSWER_PHASE);
            builder.endObject();
            wroteItem = true;
        }

        if (hasToolCalls) {
            for (var toolCall : message.toolCalls()) {
                writeFunctionCall(builder, toolCall);
            }
            wroteItem = true;
        }

        if (wroteItem == false) {
            throw badRequest("[assistant] message content is required");
        }
    }

    /**
     * Rebuilds reasoning input items from the details in this issuer's format, grouped by item id in the order each id
     * first appears. Details from other issuers, or without an id, are dropped. An item is replayed only when it has
     * encrypted content or raw reasoning text, because a summary alone is a paraphrase the model ignores.
     *
     * @return whether any item was written
     */
    private boolean writeReasoningItems(XContentBuilder builder, @Nullable List<ReasoningDetail> details) throws IOException {
        if (details == null || details.isEmpty()) {
            return false;
        }

        var items = new LinkedHashMap<String, ReasoningItem>();
        for (var detail : details) {
            if (Strings.isNullOrEmpty(detail.id()) || reasoningFormat.equals(detail.format()) == false) {
                continue;
            }
            var item = items.computeIfAbsent(detail.id(), id -> new ReasoningItem());
            switch (detail) {
                case ReasoningDetail.TextReasoningDetail text -> {
                    if (Strings.isNullOrEmpty(text.text()) == false) {
                        item.content.add(text.text());
                    }
                }
                case ReasoningDetail.SummaryReasoningDetail summary -> {
                    if (Strings.isNullOrEmpty(summary.summary()) == false) {
                        item.summary.add(summary.summary());
                    }
                }
                case ReasoningDetail.EncryptedReasoningDetail encrypted -> {
                    if (item.encryptedContent == null) {
                        item.encryptedContent = encrypted.data();
                    }
                }
            }
        }

        var wrote = false;
        for (Map.Entry<String, ReasoningItem> entry : items.entrySet()) {
            var item = entry.getValue();
            if (item.encryptedContent == null && item.content.isEmpty()) {
                continue;
            }
            builder.startObject();
            builder.field(TYPE_FIELD, REASONING_TYPE);
            builder.field(ID_FIELD, entry.getKey());
            builder.startArray(SUMMARY_FIELD);
            for (var summary : item.summary) {
                builder.startObject().field(TYPE_FIELD, SUMMARY_TEXT_TYPE).field(TEXT_FIELD, summary).endObject();
            }
            builder.endArray();
            if (item.content.isEmpty() == false) {
                builder.startArray(CONTENT_FIELD);
                for (var text : item.content) {
                    builder.startObject().field(TYPE_FIELD, REASONING_TEXT_TYPE).field(TEXT_FIELD, text).endObject();
                }
                builder.endArray();
            }
            if (item.encryptedContent != null) {
                builder.field(ENCRYPTED_CONTENT_FIELD, item.encryptedContent);
            }
            builder.endObject();
            wrote = true;
        }
        return wrote;
    }

    private static final class ReasoningItem {
        private final List<String> content = new ArrayList<>();
        private final List<String> summary = new ArrayList<>();
        private String encryptedContent;
    }

    private static void writeFunctionCall(XContentBuilder builder, ToolCall toolCall) throws IOException {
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
        // Tool results reference the call by call_id. The unified message has no fc_ item id to send.
        builder.field(CALL_ID_FIELD, toolCall.id());
        builder.field(NAME_FIELD, toolCall.function().name());
        var arguments = toolCall.function().arguments();
        builder.field(ARGUMENTS_FIELD, Strings.isNullOrEmpty(arguments) ? "{}" : arguments);
        builder.endObject();
    }

    private static void writeFunctionCallOutput(XContentBuilder builder, Message message) throws IOException {
        if (Strings.isNullOrEmpty(message.toolCallId())) {
            throw badRequest("[tool_call_id] is required for [tool] messages");
        }
        builder.startObject();
        builder.field(TYPE_FIELD, FUNCTION_CALL_OUTPUT_TYPE);
        builder.field(CALL_ID_FIELD, message.toolCallId());

        var parts = contentParts(message.content());
        var textOnly = parts.stream().allMatch(part -> part instanceof ContentObject.ContentObjectText);
        if (textOnly) {
            var output = new StringBuilder();
            for (var part : parts) {
                output.append(((ContentObject.ContentObjectText) part).text());
            }
            builder.field(OUTPUT_FIELD, output.toString());
        } else {
            builder.startArray(OUTPUT_FIELD);
            for (var part : parts) {
                // The upstream rejects an empty text part.
                if (part instanceof ContentObject.ContentObjectText text && Strings.isNullOrEmpty(text.text())) {
                    continue;
                }
                writeInputContent(builder, part, TOOL_ROLE);
            }
            builder.endArray();
        }
        builder.endObject();
    }

    private static List<ContentObject> contentParts(@Nullable Content content) {
        return switch (content) {
            case null -> List.of();
            case ContentString string -> List.of(new ContentObject.ContentObjectText(string.content()));
            case ContentObjects objects -> objects.contentObjects();
        };
    }

    private static void writeInputContent(XContentBuilder builder, ContentObject part, String role) throws IOException {
        switch (part) {
            case ContentObject.ContentObjectText text -> {
                if (Strings.isNullOrEmpty(text.text())) {
                    throw badRequest(Strings.format("[%s] message text content must not be empty", role));
                }
                builder.startObject().field(TYPE_FIELD, INPUT_TEXT_TYPE).field(TEXT_FIELD, text.text()).endObject();
            }
            case ContentObject.ContentObjectImage image -> {
                if (SYSTEM_ROLE.equals(role) || DEVELOPER_ROLE.equals(role)) {
                    throw badRequest(Strings.format("[%s] messages only support text content", role));
                }
                builder.startObject();
                builder.field(TYPE_FIELD, INPUT_IMAGE_TYPE);
                builder.field("image_url", image.imageUrl().url());
                builder.field("detail", image.imageUrl().detail() == null ? "auto" : image.imageUrl().detail().toString());
                builder.endObject();
            }
            case ContentObject.ContentObjectFile file -> {
                if (SYSTEM_ROLE.equals(role) || DEVELOPER_ROLE.equals(role)) {
                    throw badRequest(Strings.format("[%s] messages only support text content", role));
                }
                var fields = file.fileFields();
                builder.startObject();
                builder.field(TYPE_FIELD, INPUT_FILE_TYPE);
                if (fields.fileData() != null) {
                    builder.field("file_data", fields.fileData());
                }
                if (fields.fileId() != null) {
                    builder.field("file_id", fields.fileId());
                }
                if (fields.filename() != null) {
                    builder.field("filename", fields.filename());
                }
                builder.endObject();
            }
        }
    }

    /**
     * Responses function tools are flat, not nested under {@code function}. Responses also enforces strict schemas
     * unless told otherwise while Chat Completions does not, so an unset {@code strict} is sent as false to keep optional
     * parameters optional. A tool without parameters gets an empty object schema, which Responses requires.
     */
    private static void writeTool(XContentBuilder builder, Tool tool) throws IOException {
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
     * Without tools, a choice that asks for no call is dropped and one that forces a call is rejected, because
     * the Responses API rejects a tool choice with no tools.
     */
    /**
     * Without tools, a choice that asks for nothing is dropped and one that forces a call is rejected. A named function
     * must be one of the tools, as on EIS, so a typo fails here instead of reaching OpenAI as a different request.
     */
    private static void writeToolChoice(XContentBuilder builder, @Nullable ToolChoice toolChoice, @Nullable List<Tool> tools)
        throws IOException {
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
     * Translates only what the caller set. {@code enabled: false} turns reasoning off with effort {@code none}, whatever
     * effort was also sent. A summary is requested only when the caller asked for one and reasoning is neither off nor
     * excluded, since an excluded summary would be discarded.
     */
    private static void writeReasoning(XContentBuilder builder, Reasoning reasoning) throws IOException {
        var off = Boolean.FALSE.equals(reasoning.enabled());
        String effort = off ? NONE_EFFORT : reasoning.effort() == null ? null : reasoning.effort().toString();
        String summary = off || Boolean.TRUE.equals(reasoning.exclude()) || reasoning.summary() == null
            ? null
            : reasoning.summary().toString();
        if (effort == null && summary == null) {
            return;
        }
        builder.startObject(REASONING_FIELD);
        if (effort != null) {
            builder.field(EFFORT_FIELD, effort);
        }
        if (summary != null) {
            builder.field(SUMMARY_FIELD, summary);
        }
        builder.endObject();
    }

    private static ElasticsearchStatusException badRequest(String message) {
        return new ElasticsearchStatusException(message, RestStatus.BAD_REQUEST);
    }
}
