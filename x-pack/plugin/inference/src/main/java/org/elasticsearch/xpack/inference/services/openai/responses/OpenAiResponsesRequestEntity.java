/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.UnifiedCompletionRequestBody;
import org.elasticsearch.inference.completion.Content;
import org.elasticsearch.inference.completion.ContentObject;
import org.elasticsearch.inference.completion.Message;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.inference.external.http.sender.UnifiedChatInput;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.ASSISTANT_ROLE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.COMMENTARY_PHASE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.CONTENT_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.DEVELOPER_ROLE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.ENCRYPTED_REASONING_INCLUDE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.FINAL_ANSWER_PHASE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.INCLUDE_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.INPUT_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.MAX_OUTPUT_TOKENS_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.MESSAGE_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.MODEL_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.OUTPUT_TEXT_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.PHASE_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.ROLE_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.STORE_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.STREAM_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.SYSTEM_ROLE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.TEMPERATURE_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.TEXT_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.TOOL_ROLE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.TOP_P_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.TYPE_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.USER_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.USER_ROLE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.badRequest;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.contentParts;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.inputContent;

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

    /**
     * {@code temperature} and {@code top_p} are forwarded as sent, and OpenAI rejects them on models that don't take them.
     * EIS instead drops them for those models, which it knows from its model catalog.
     */
    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        if (request.stop() != null && request.stop().isEmpty() == false) {
            throw badRequest("[stop] is not supported by the OpenAI Responses API");
        }

        builder.startObject();
        builder.field(MODEL_FIELD, modelId);
        convertMessages(builder, request.messages());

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

        OpenAiResponsesReasoning.reasoning(builder, request.reasoning());
        OpenAiResponsesTools.convertTools(builder, request.tools());
        OpenAiResponsesTools.toolChoice(builder, request.toolChoice(), request.tools());

        if (Strings.isNullOrEmpty(user) == false) {
            builder.field(USER_FIELD, user);
        }

        builder.endObject();
        return builder;
    }

    /**
     * Converts messages in order, each to one or more input items by role: {@code system}, {@code developer} and
     * {@code user} to an input message, {@code assistant} to its items, and {@code tool} to a function call output. Any
     * other role, or none, is rejected.
     */
    private void convertMessages(XContentBuilder builder, @Nullable List<Message> messages) throws IOException {
        builder.startArray(INPUT_FIELD);
        for (var message : messages == null ? List.<Message>of() : messages) {
            var role = message.role();
            if (role == null) {
                throw badRequest("[role] is required for every message");
            }
            switch (role) {
                case SYSTEM_ROLE, DEVELOPER_ROLE, USER_ROLE -> inputMessage(builder, role, message.content());
                case ASSISTANT_ROLE -> assistantItems(builder, message);
                case TOOL_ROLE -> OpenAiResponsesTools.functionCallOutput(builder, message);
                default -> throw badRequest(Strings.format("Unsupported message role [%s] for the OpenAI Responses API", role));
            }
        }
        builder.endArray();
    }

    /**
     * Converts a system, developer or user message. Content is required, and a string is one text part.
     */
    private static void inputMessage(XContentBuilder builder, String role, @Nullable Content content) throws IOException {
        var parts = contentParts(content);
        if (parts.isEmpty()) {
            throw badRequest(Strings.format("[%s] message content is required", role));
        }
        builder.startObject();
        builder.field(TYPE_FIELD, MESSAGE_TYPE);
        builder.field(ROLE_FIELD, role);
        builder.startArray(CONTENT_FIELD);
        for (var part : parts) {
            inputContent(builder, part, role);
        }
        builder.endArray();
        builder.endObject();
    }

    /**
     * Replays an assistant turn in the order the Responses API produced it: its reasoning items in this issuer's format,
     * then its text as one message with a phase, then its tool calls. The plain reasoning string is not replayed. A turn
     * that produces no item is rejected.
     */
    private void assistantItems(XContentBuilder builder, Message message) throws IOException {
        var wroteItem = OpenAiResponsesReasoningItem.toInputItems(builder, message.reasoningDetails(), reasoningFormat);

        var texts = outputText(message);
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
            builder.field(PHASE_FIELD, phase(message));
            builder.endObject();
            wroteItem = true;
        }

        if (OpenAiResponsesTools.functionCalls(builder, message.toolCalls())) {
            wroteItem = true;
        }

        if (wroteItem == false) {
            throw badRequest("[assistant] message content is required");
        }
    }

    /**
     * The assistant's text, sent as {@code output_text} because Responses rejects {@code input_text} on assistant
     * messages. An empty part is the placeholder content of a tool-call turn and is skipped. Non-text content is rejected.
     */
    private static List<String> outputText(Message message) {
        var texts = new ArrayList<String>();
        for (var part : contentParts(message.content())) {
            if (part instanceof ContentObject.ContentObjectText text) {
                if (Strings.isNullOrEmpty(text.text()) == false) {
                    texts.add(text.text());
                }
            } else {
                throw badRequest("[assistant] messages only support text content");
            }
        }
        return texts;
    }

    /**
     * The unified message has no phase, so it is inferred: text sent with tool calls is commentary, and anything else is
     * the final answer.
     */
    private static String phase(Message message) {
        return message.toolCalls() != null && message.toolCalls().isEmpty() == false ? COMMENTARY_PHASE : FINAL_ANSWER_PHASE;
    }
}
